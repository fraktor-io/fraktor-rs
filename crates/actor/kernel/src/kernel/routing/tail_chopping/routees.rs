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

use fraktor_actor_domain::routing::{TailChoppingSchedule, TailChoppingStep};

use super::TailChoppingRequest;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::scheduler::{InlineTaskExecutor, ScheduleError, TaskExecutor};
use crate::kernel::actor::Status;
use crate::kernel::draw_count::{draw, DrawCount};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_context::{report_panic_of, submit, SubmitFailure};
use crate::kernel::execution_host::resume_panic;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::{Message, UntakenMessage};
use crate::kernel::pattern::AskError;
use crate::kernel::routing::{AskTimeoutError, CustomRoutee, Routee, RouterDeliveryError};
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::timing::timeout::Timeout;
use crate::kernel::UserValue;

#[cfg(test)]
#[path = "routees_test.rs"]
mod tests;

const INITIAL_SHUFFLE_SEED: u64 = 0x517C_C1B7_2722_0A95;

static SHUFFLED: DrawCount = DrawCount::new();

/// The routees selected for one tail-chopping delivery.
///
/// Mirrors `org.apache.pekko.routing.TailChoppingRoutees`
/// (`routing/TailChopping.scala:537-576`).
pub(crate) struct TailChoppingRoutees {
  /// Each keeps the panic of its drop inside, as whoever lets go last drops them in one go (#4224).
  routees: Arc<[UserValue<Routee>]>,
  within: Duration,
  interval: Duration,
  context: Option<Arc<dyn TaskExecutor>>,
}

impl TailChoppingRoutees {
  /// `context` asks the routees and runs the deadlines of the deliveries, as
  /// the execution context of the original does; `None` stands for the default
  /// one.
  pub(crate) fn new(
    routees: &[Routee],
    within: Duration,
    interval: Duration,
    context: Option<Arc<dyn TaskExecutor>>,
  ) -> Self {
    Self { routees: routees.iter().cloned().map(UserValue::new).collect(), within, interval, context }
  }

  fn system(&self) -> Option<Arc<SharedTables>> {
    self.routees.iter().find_map(|routee| match &**routee {
      | Routee::ActorRef(actor) => actor.system_tables(),
      | Routee::ActorSelection(selection) => selection.anchor().system_tables(),
      | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => None,
    })
  }

  /// Returns the order in which one delivery asks the routees, as their
  /// positions.
  fn shuffled_order(&self) -> Vec<usize> {
    let mut order: Vec<usize> = (0..self.routees.len()).collect();
    let mut seed = SHUFFLED.next_state(INITIAL_SHUFFLE_SEED);
    for idx in (1..order.len()).rev() {
      let swap_with = (draw(&mut seed) as usize) % (idx + 1);
      order.swap(idx, swap_with);
    }
    order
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

  /// Hands the first question to the dispatcher, and books the deadline of the delivery behind it, as the
  /// original does (`TailChopping.scala:83-104`). Each of the other questions is an interval after the one
  /// before. A dispatcher that refuses the first question ends the delivery without a deadline. When the delivery
  /// ends before that, the message goes here, also while the failure of `sender` unwinds, and the system
  /// of `dead_letters` logs a panic of its drop (#4178).
  fn deliver(&self, message: Message, sender: ActorRef, dead_letters: &ActorRef) {
    let owner = || dead_letters.system_tables();
    let message = UntakenMessage::new(message, &owner);
    let system = dead_letters.dead_letters_owner().and_then(Weak::upgrade);
    if let Err(cause) = self.check_interval(system.as_ref()) {
      sender.tell(Status::failure(cause), dead_letters.clone());
      return;
    }
    let within_nanos = u64::try_from(self.within.as_nanos()).unwrap_or(u64::MAX);
    if !TailChoppingSchedule::is_positive_duration(within_nanos) {
      let cause = AskTimeoutError::new(format!("Ask timed out on [{sender}] after [0 ms]"));
      sender.tell(Status::failure(cause), dead_letters.clone());
      return;
    }
    let Some(system) = system else {
      sender.tell(Status::failure(RouterDeliveryError::NoActorSystem), dead_letters.clone());
      return;
    };
    let order = Arc::new(self.shuffled_order());
    let sender_label = format!("{sender}");
    let context = self.context.clone().unwrap_or_else(|| {
      if system.runs_on_threads() {
        system.execution_context()
      } else {
        system.default_task_executor()
      }
    });
    let request = Arc::new(TailChoppingRequest::new(
      order.len(),
      sender,
      dead_letters.clone(),
      Arc::downgrade(&system),
      Arc::clone(&context),
    ));
    let expire_request = Arc::clone(&request);
    let within_millis = self.within.as_millis();
    let expire = Box::new(move || {
      let cause = AskTimeoutError::new(format!("Ask timed out on [{sender_label}] after [{within_millis} ms]"));
      expire_request.complete(Message::new(Status::failure(cause)));
    });
    let mut is_asked = false;
    message.give_to(|message| {
      let rounds = Rounds {
        system: Arc::downgrade(&system),
        request: Arc::clone(&request),
        routees: Arc::clone(&self.routees),
        order,
        message: DropOneByOne(Some(message)),
        within: self.within,
        interval: self.interval,
        context: Arc::clone(&context),
      };
      is_asked = rounds.start();
    });
    if !is_asked {
      return;
    }
    match system.arm_router_deadline(self.within, Some(&context), expire) {
      | Ok(key) => request.set_within_key(key),
      | Err(error) => {
        let failure = error.map_or_else(|| Status::failure(RouterDeliveryError::SystemNotRunning), Status::failure);
        request.complete(Message::new(failure));
      },
    }
  }
}

/// The questions of one delivery, each an interval after the one before.
#[derive(Clone)]
struct Rounds {
  system: Weak<SharedTables>,
  request: Arc<TailChoppingRequest>,
  routees: Arc<[UserValue<Routee>]>,
  order: Arc<Vec<usize>>,
  /// The message, which is there as long as its rounds. It may go while the failure of a routee unwinds.
  message: DropOneByOne<Option<Message>>,
  within: Duration,
  interval: Duration,
  context: Arc<dyn TaskExecutor>,
}

impl Rounds {
  /// Runs the first round. It has no delay, so the original hands it to the
  /// router's dispatcher at once (`LightArrayRevolverScheduler.scala:223-227`). A send
  /// returns nothing here, so the dispatcher reports a refusal instead of throwing it to
  /// the sender. A panic of that report reaches the sender in its place.
  ///
  /// Returns whether the dispatcher has taken the round.
  fn start(self) -> bool {
    let (request, context) = (Arc::clone(&self.request), Arc::clone(&self.context));
    match submit(&context, Box::new(move || self.run())) {
      | Ok(()) => true,
      | Err(refusal @ SubmitFailure::Refused(_)) => {
        request.abandon();
        refusal.report_to(&context);
        false
      },
      | Err(SubmitFailure::Unwound(payload)) => {
        request.abandon();
        resume_panic(payload);
      },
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
    let routee = self.order.get(index).and_then(|&position| self.routees.get(position)).map(|routee| &**routee);
    if let (Some(routee), Some(message)) = (routee, self.message.as_ref()) {
      self.ask(routee, message.clone());
    }
    if !arm_next {
      return;
    }
    let (request, next) = (Arc::clone(&self.request), self.clone());
    if let Ok(key) = system.arm_router_deadline(self.interval, Some(&self.context), Box::new(move || next.run())) {
      request.set_interval_key(generation, key);
    }
  }

  /// Asks `routee`, and completes the request with what its ask ends with, as
  /// `promise.completeWith(ref.ask(message))` does (`TailChopping.scala:93-102`).
  ///
  /// The ask has a reply address and a deadline of its own, `within` after this round begins
  /// (`AskSupport.scala:724-746`), and both outlive the request. A routee that has already been
  /// terminated, and a deadline that the scheduler does not take, fail the ask and the request at
  /// once (`AskSupport.scala:371-382`). A routee that is neither an actor nor a selection is not
  /// asked, and the round passes.
  fn ask(&self, routee: &Routee, message: Message) {
    let (within, question) = (Timeout::new(self.within), message.payload_type_name());
    let asked = match routee {
      | Routee::ActorRef(actor) => actor.ask_question(within, question, None, |_| message),
      | Routee::ActorSelection(selection) => selection.ask_question(within, question, None, |_| message),
      | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => return,
    };
    let request = Arc::clone(&self.request);
    // `completeWith` runs on the parasitic context, whose reporter prints the panic of a report. The
    // routee that replies goes on.
    asked.into_on_complete(move |result| {
      report_panic_of(|| request.complete(Self::answer_of(result)), &InlineTaskExecutor::new());
    });
  }

  /// What `pipeTo` sends for the end of an ask (`PipeToSupport.scala:31-36`).
  fn answer_of(result: Result<Message, AskError>) -> Message {
    let failure = match result {
      | Ok(reply) => return reply,
      | Err(AskError::AskTimedOut(cause)) => Status::failure(cause),
      | Err(AskError::Failed(cause)) => Status::from_cause_arc(cause),
      | Err(error @ AskError::WaitTimedOut) => Status::failure(error),
    };
    Message::new(failure)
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
