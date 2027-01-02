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

use alloc::{format, vec::Vec};
use core::time::Duration;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::Status;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::{Message, UntakenMessage};
use crate::kernel::routing::{
  scatter_gather::ScatterGatherReply, scatter_gather::ScatterGatherRequest, AskTimeoutError, CustomRoutee, Routee,
  RouterDeliveryError, TimeoutError,
};
use crate::kernel::sync::{Arc, Weak};

#[cfg(test)]
#[path = "routees_test.rs"]
mod tests;

/// The routees selected for one scatter-gather delivery.
///
/// Mirrors `ScatterGatherFirstCompletedRoutees` (`routing/ScatterGatherFirstCompleted.scala:54-77`),
/// a routee and not a reference: the router hands it out as a
/// [`Routee::Custom`], so nothing can address it, select from it or watch it.
pub(crate) struct ScatterGatherRoutees {
  routees: DropOneByOne<Vec<Routee>>,
  within: Duration,
}

impl ScatterGatherRoutees {
  pub(crate) fn new(routees: Vec<Routee>, within: Duration) -> Self {
    Self { routees: DropOneByOne(routees), within }
  }

  /// Returns the system of the first routee that has one, whose scheduler
  /// keeps the deadlines and whose dead letters take what nobody receives.
  fn system(&self) -> Option<Arc<SharedTables>> {
    self.routees.iter().find_map(|routee| match routee {
      | Routee::ActorRef(actor) => actor.system_tables(),
      | Routee::ActorSelection(selection) => selection.anchor().system_tables(),
      | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => None,
    })
  }

  /// Asks every routee. The handle of `message` that stays here goes behind them: when none of them has
  /// kept the message and its drop panics, the system of `dead_letters` logs that.
  fn deliver(&self, message: Message, sender: ActorRef, dead_letters: &ActorRef) {
    UntakenMessage::new(message, &|| dead_letters.system_tables())
      .lend(|message| self.ask_all(message, sender, dead_letters));
  }

  fn ask_all(&self, message: &Message, sender: ActorRef, dead_letters: &ActorRef) {
    if self.routees.is_empty() {
      sender.tell(Status::failure(TimeoutError::new("Timeout due to no routees")), dead_letters.clone());
      return;
    }
    if !self.routees.iter().any(|routee| matches!(routee, Routee::ActorRef(_) | Routee::ActorSelection(_))) {
      return;
    }
    let Some(system) = dead_letters.dead_letters_owner().and_then(Weak::upgrade) else {
      sender.tell(Status::failure(RouterDeliveryError::NoActorSystem), dead_letters.clone());
      return;
    };
    let request = Arc::new(ScatterGatherRequest::new(dead_letters.clone()));
    for routee in self.routees.iter() {
      self.ask(routee, message, &request, &system);
    }
    request.pipe_to(sender);
  }

  /// The system whose scheduler keeps the deadline of the ask to `routee`.
  /// Pekko asks each routee with `ref.ask`, whose `PromiseActorRef` takes the
  /// scheduler of the routee's provider (`pattern/AskSupport.scala` L379,
  /// L725), so the deadline ends with the routee's system. A routee with no
  /// system of its own, such as a function reference, uses the router's.
  fn system_of(routee: &Routee, router_system: &Arc<SharedTables>) -> Arc<SharedTables> {
    let routee_system = match routee {
      | Routee::ActorRef(actor) => actor.system_tables(),
      | Routee::ActorSelection(selection) => selection.anchor().system_tables(),
      | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => None,
    };
    routee_system.unwrap_or_else(|| Arc::clone(router_system))
  }

  fn ask(&self, routee: &Routee, message: &Message, request: &Arc<ScatterGatherRequest>, system: &Arc<SharedTables>) {
    let message_type = message.payload_type_name();
    let target = match routee {
      | Routee::ActorRef(actor) if actor.mailbox_is_closed() => {
        actor.send_message(message.clone(), request.dead_letters().clone());
        let cause = AskTimeoutError::new(format!(
          "Recipient [{actor}] had already been terminated. Message of type [{message_type}]."
        ));
        request.complete(Message::new(Status::failure(cause)));
        return;
      },
      | Routee::ActorRef(actor) => format!("{actor}"),
      | Routee::ActorSelection(selection) => format!("{selection:?}"),
      | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => return,
    };
    if self.within.is_zero() {
      let cause = ScheduleError::InvalidPeriod(format!(
        "Timeout length must be positive, question not sent to [{target}]. Message of type [{message_type}]."
      ));
      request.complete(Message::new(Status::failure(cause)));
    } else if let Some(reply) =
      ScatterGatherReply::start(&Self::system_of(routee, system), request, self.within, target, message_type)
    {
      routee.send(message.clone(), reply);
    }
  }
}

impl CustomRoutee for ScatterGatherRoutees {
  /// Asks every routee and pipes the first answer to `sender`, as
  /// `ScatterGatherFirstCompletedRoutees.send` does. The system is that of
  /// the routees, or of `sender` when no routee has one; with neither,
  /// `sender` is answered from the reference that stands for no sender.
  fn send(&self, message: Message, sender: ActorRef) {
    let system = self.system().or_else(|| sender.system_tables());
    let dead_letters = system.map_or_else(|| sender.no_sender(), |system| system.dead_letters());
    self.deliver(message, sender, &dead_letters);
  }

  fn send_with_dead_letters(&self, message: Message, sender: ActorRef, dead_letters: &ActorRef) {
    self.deliver(message, sender, dead_letters);
  }
}
