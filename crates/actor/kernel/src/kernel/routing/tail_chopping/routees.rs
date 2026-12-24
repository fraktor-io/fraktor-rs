// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Custom routee executing one tail-chopping delivery across shuffled routees.

use alloc::{boxed::Box, format, string::String, vec::Vec};
use core::time::Duration;

use fraktor_actor_kernel_domain::routing::{TailChoppingSchedule, TailChoppingStep};

use super::{TailChoppingReply, TailChoppingRequest};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::actor::scheduler::{ScheduleError, TaskExecutor};
use crate::kernel::actor::Status;
use crate::kernel::draw_count::{draw, DrawCount};
use crate::kernel::execution_host::{catch_unwind, resume_panic};
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Message;
use crate::kernel::routing::{AskTimeoutException, CustomRoutee, Routee};
use crate::kernel::sync::{Arc, Weak};

const INITIAL_SHUFFLE_SEED: u64 = 0x517C_C1B7_2722_0A95;

static SHUFFLED: DrawCount = DrawCount::new();

/// The routees selected for one tail-chopping delivery.
///
/// Mirrors `org.apache.pekko.routing.TailChoppingRoutees`
/// (`routing/TailChopping.scala:537-576`).
pub(crate) struct TailChoppingRoutees {
  routees: Vec<Routee>,
  within: Duration,
  interval: Duration,
  context: Option<Arc<dyn TaskExecutor>>,
}

impl TailChoppingRoutees {
  /// `context` asks the routees and runs the deadlines of the deliveries, as
  /// the execution context of the original does; `None` stands for the default
  /// one.
  pub(crate) fn new(
    routees: Vec<Routee>,
    within: Duration,
    interval: Duration,
    context: Option<Arc<dyn TaskExecutor>>,
  ) -> Self {
    Self { routees, within, interval, context }
  }

  fn system(&self) -> Option<Arc<SharedTables>> {
    self.routees.iter().find_map(|routee| match routee {
      | Routee::ActorRef(actor) => actor.system_tables(),
      | Routee::ActorSelection(selection) => selection.anchor().system_tables(),
      | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => None,
    })
  }

  fn shuffled_routees(&self) -> Vec<Routee> {
    let mut routees = self.routees.clone();
    let mut seed = SHUFFLED.next_state(INITIAL_SHUFFLE_SEED);
    for idx in (1..routees.len()).rev() {
      let swap_with = (draw(&mut seed) as usize) % (idx + 1);
      routees.swap(idx, swap_with);
    }
    routees
  }

  /// Refuses an interval that the scheduler would not take, before anyone is
  /// asked (`LightArrayRevolverScheduler.scala:127-132`).
  fn check_interval(&self, system: Option<&Arc<SharedTables>>) -> Result<(), ScheduleError> {
    let interval_nanos = u64::try_from(self.interval.as_nanos()).unwrap_or(u64::MAX);
    if !TailChoppingSchedule::is_positive_duration(interval_nanos) {
      return Err(ScheduleError::InvalidPeriod(String::from("delay must be > 0")));
    }
    system.map_or(Ok(()), |system| system.check_router_delay(self.interval))
  }

  fn deliver(&self, message: Message, sender: ActorRef, dead_letters: &ActorRef) {
    let system = dead_letters.dead_letters_owner().and_then(Weak::upgrade);
    if let Err(cause) = self.check_interval(system.as_ref()) {
      sender.tell(Status::failure(cause), dead_letters.clone());
      return;
    }
    let within_nanos = u64::try_from(self.within.as_nanos()).unwrap_or(u64::MAX);
    if !TailChoppingSchedule::is_positive_duration(within_nanos) {
      let cause = AskTimeoutException::new(format!("Ask timed out on [{sender}] after [0 ms]"));
      sender.tell(Status::failure(cause), dead_letters.clone());
      return;
    }
    let Some(system) = system else {
      let cause = IllegalStateException::new(String::from("Tail-chopping requires the actor system's dead letters"));
      sender.tell(Status::failure(cause), dead_letters.clone());
      return;
    };
    let shuffled = Arc::new(self.shuffled_routees());
    let sender_label = format!("{sender}");
    let context = self.context.clone().unwrap_or_else(|| {
      if system.runs_on_threads() {
        system.execution_context()
      } else {
        system.default_task_executor()
      }
    });
    let request = Arc::new(TailChoppingRequest::new(
      shuffled.len(),
      sender,
      dead_letters.clone(),
      Arc::downgrade(&system),
      Arc::clone(&context),
    ));
    let expire_request = Arc::clone(&request);
    let within_millis = self.within.as_millis();
    let expire = Box::new(move || {
      let cause = AskTimeoutException::new(format!("Ask timed out on [{sender_label}] after [{within_millis} ms]"));
      expire_request.complete(Message::new(Status::failure(cause)));
    });
    let within_key = match system.arm_router_deadline(self.within, Some(&context), expire) {
      | Ok(key) => key,
      | Err(error) => {
        let message = error
          .map_or_else(|| String::from("Tail-chopping requires a running system with a clock"), |err| format!("{err}"));
        request.complete(Message::new(Status::failure(IllegalStateException::new(message))));
        return;
      },
    };
    request.set_within_key(within_key);
    let interval = self.interval;
    let rounds = Rounds { system: Arc::downgrade(&system), request, shuffled, message, interval, context };
    rounds.start(&system);
  }
}

/// The questions of one delivery, each an interval after the one before.
#[derive(Clone)]
struct Rounds {
  system: Weak<SharedTables>,
  request: Arc<TailChoppingRequest>,
  shuffled: Arc<Vec<Routee>>,
  message: Message,
  interval: Duration,
  context: Arc<dyn TaskExecutor>,
}

impl Rounds {
  /// Runs the first round. It has no delay, so the original hands it to the
  /// router's dispatcher at once, and a refusal goes to the caller of `send`
  /// (`LightArrayRevolverScheduler.scala:223-227`). A system driven by hand has
  /// no thread to hand it to.
  fn start(self, system: &SharedTables) {
    if !system.runs_on_threads() {
      self.run();
      return;
    }
    let (request, context) = (Arc::clone(&self.request), Arc::clone(&self.context));
    if let Err(refusal) = catch_unwind(|| context.execute(Box::new(move || self.run()))) {
      request.abandon();
      resume_panic(refusal);
    }
  }

  /// Asks the next routee and books the round after it.
  fn run(self) {
    let Some(system) = self.system.upgrade() else {
      return;
    };
    let (step, arm_next, generation) = self.request.next_step();
    let TailChoppingStep::SendTo(index) = step else {
      return;
    };
    if let Some(routee @ (Routee::ActorRef(_) | Routee::ActorSelection(_))) = self.shuffled.get(index) {
      let reply = TailChoppingReply::start(&system, &self.request);
      routee.send(self.message.clone(), reply);
    }
    if !arm_next {
      return;
    }
    let (request, next) = (Arc::clone(&self.request), self.clone());
    if let Ok(key) = system.arm_router_deadline(self.interval, Some(&self.context), Box::new(move || next.run())) {
      request.set_interval_key(generation, key);
    }
  }
}

impl CustomRoutee for TailChoppingRoutees {
  fn send(&self, message: Message, sender: ActorRef) {
    let system = self.system().or_else(|| sender.system_tables());
    let dead_letters = system.map_or_else(|| sender.no_sender(), |system| system.dead_letters());
    self.deliver(message, sender, &dead_letters);
  }

  fn send_with_dead_letters(&self, message: Message, sender: ActorRef, dead_letters: &ActorRef) {
    self.deliver(message, sender, dead_letters);
  }
}
