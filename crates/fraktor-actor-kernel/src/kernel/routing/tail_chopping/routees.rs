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
use portable_atomic::{AtomicU64, Ordering};

use super::{TailChoppingReply, TailChoppingRequest};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::Status;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Message;
use crate::kernel::routing::{AskTimeoutException, CustomRoutee, Routee};
use crate::kernel::sync::{Arc, Weak};

const SPLITMIX_INCREMENT: u64 = 0x9E37_79B9_7F4A_7C15;
const INITIAL_SHUFFLE_SEED: u64 = 0x517C_C1B7_2722_0A95;

static SHUFFLE_SEED: AtomicU64 = AtomicU64::new(INITIAL_SHUFFLE_SEED);

/// The routees selected for one tail-chopping delivery.
///
/// Mirrors `org.apache.pekko.routing.TailChoppingRoutees`
/// (`routing/TailChopping.scala:537-576`).
pub(crate) struct TailChoppingRoutees {
  routees: Vec<Routee>,
  within: Duration,
  interval: Duration,
}

impl TailChoppingRoutees {
  pub(crate) fn new(routees: Vec<Routee>, within: Duration, interval: Duration) -> Self {
    Self { routees, within, interval }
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
    let mut seed = SHUFFLE_SEED.fetch_add(SPLITMIX_INCREMENT, Ordering::Relaxed);
    for idx in (1..routees.len()).rev() {
      seed = seed.wrapping_add(SPLITMIX_INCREMENT);
      let mut z = seed;
      z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
      z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
      z ^= z >> 31;
      let swap_with = (z as usize) % (idx + 1);
      routees.swap(idx, swap_with);
    }
    routees
  }

  fn deliver(&self, message: Message, sender: ActorRef, dead_letters: &ActorRef) {
    let within_nanos = u64::try_from(self.within.as_nanos()).unwrap_or(u64::MAX);
    if !TailChoppingSchedule::is_positive_duration(within_nanos) {
      let cause = AskTimeoutException::new(format!("Ask timed out on [{sender}] after [0 ms]"));
      sender.tell(Status::failure(cause), dead_letters.clone());
      return;
    }
    let interval_nanos = u64::try_from(self.interval.as_nanos()).unwrap_or(u64::MAX);
    if !TailChoppingSchedule::is_positive_duration(interval_nanos) {
      let cause = ScheduleError::InvalidPeriod(String::from("delay must be > 0"));
      sender.tell(Status::failure(cause), dead_letters.clone());
      return;
    }
    let Some(system) = dead_letters.dead_letters_owner().and_then(Weak::upgrade) else {
      let cause = IllegalStateException::new(String::from("Tail-chopping requires the actor system's dead letters"));
      sender.tell(Status::failure(cause), dead_letters.clone());
      return;
    };
    let shuffled = Arc::new(self.shuffled_routees());
    let sender_label = format!("{sender}");
    let request =
      Arc::new(TailChoppingRequest::new(shuffled.len(), sender, dead_letters.clone(), Arc::downgrade(&system)));
    let expire_request = Arc::clone(&request);
    let within_millis = self.within.as_millis();
    let expire = Box::new(move || {
      let cause = AskTimeoutException::new(format!("Ask timed out on [{sender_label}] after [{within_millis} ms]"));
      expire_request.complete(Message::new(Status::failure(cause)));
    });
    let within_key = match system.arm_scatter_gather_timeout(self.within, expire) {
      | Ok(key) => key,
      | Err(error) => {
        let message = error
          .map_or_else(|| String::from("Tail-chopping requires a running system with a clock"), |err| format!("{err}"));
        request.complete(Message::new(Status::failure(IllegalStateException::new(message))));
        return;
      },
    };
    request.set_within_key(within_key);
    Self::send_next_and_schedule(&system, &request, &shuffled, &message, self.interval);
  }

  fn send_next_and_schedule(
    system: &Arc<SharedTables>,
    request: &Arc<TailChoppingRequest>,
    shuffled: &Arc<Vec<Routee>>,
    message: &Message,
    interval: Duration,
  ) {
    let (step, arm_next, generation) = request.next_step();
    let TailChoppingStep::SendTo(index) = step else {
      return;
    };
    if let Some(routee) = shuffled.get(index) {
      Self::ask_routee(system, request, routee, message);
    }
    if !arm_next {
      return;
    }
    let weak_system = Arc::downgrade(system);
    let weak_request = Arc::downgrade(request);
    let next_shuffled = Arc::clone(shuffled);
    let next_message = message.clone();
    let tick = Box::new(move || {
      if let (Some(system), Some(request)) = (weak_system.upgrade(), weak_request.upgrade()) {
        Self::send_next_and_schedule(&system, &request, &next_shuffled, &next_message, interval);
      }
    });
    if let Ok(interval_key) = system.arm_scatter_gather_timeout(interval, tick) {
      request.set_interval_key(generation, interval_key);
    }
  }

  fn ask_routee(system: &Arc<SharedTables>, request: &Arc<TailChoppingRequest>, routee: &Routee, message: &Message) {
    match routee {
      | Routee::ActorRef(_) | Routee::ActorSelection(_) => {
        let reply = TailChoppingReply::start(system, request);
        routee.send(message.clone(), reply);
      },
      | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => {},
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
