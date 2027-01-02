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

//! Destinations that a [`Router`](crate::kernel::routing::Router) can deliver messages to.

use alloc::vec::Vec;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::{Message, UntakenMessage};
use crate::kernel::routing::CustomRoutee;
use crate::kernel::sync::Arc;

/// A destination selected by a [`RoutingLogic`](crate::kernel::routing::RoutingLogic).
///
/// Mirrors `org.apache.pekko.routing.Routee`, `ActorRefRoutee`,
/// `ActorSelectionRoutee`, `SeveralRoutees`, `NoRoutee`, and a user
/// implementation of `Routee`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Routee {
  /// Sends messages directly to one [`ActorRef`].
  ActorRef(ActorRef),
  /// Sends messages via an [`ActorSelection`].
  ActorSelection(ActorSelection),
  /// Sends a clone of each message to every contained [`Routee`]. They go one by one, as two of the user's
  /// may both panic in their drop (#4224).
  Several(DropOneByOne<Vec<Routee>>),
  /// Sends messages through a destination the user writes.
  Custom(Arc<dyn CustomRoutee>),
  /// Represents the absence of any available routee.
  NoRoutee,
}

impl Routee {
  /// Delivers `message` from `sender` to this routee.
  ///
  /// Mirrors `Routee.send`: `ActorRef` forwards to the actor, `ActorSelection`
  /// delivers through the selection, `Several` delivers to each entry in order,
  /// `Custom` hands the message to the user's destination, and `NoRoutee`
  /// drops the message. When nobody keeps the message and its drop panics, the
  /// system of `sender` logs that, and the caller goes on.
  pub fn send(&self, message: Message, sender: ActorRef) {
    match self {
      | Self::ActorRef(actor_ref) => actor_ref.send_message(message, sender),
      | Self::ActorSelection(selection) => selection.send_message(message, sender),
      | Self::Several(routees) => {
        UntakenMessage::new(message, &|| sender.system_tables()).lend(|message| {
          for routee in routees.iter() {
            routee.send(message.clone(), sender.clone());
          }
        });
      },
      | Self::Custom(routee) => routee.send(message, sender),
      | Self::NoRoutee => SharedTables::drop_untaken(message, || sender.system_tables()),
    }
  }

  /// Delivers `message` from `sender`, forwarding the router's `dead_letters`
  /// to custom routees that need the routing system's clock or dead-letter sink.
  pub(crate) fn send_with_dead_letters(&self, message: Message, sender: ActorRef, dead_letters: &ActorRef) {
    match self {
      | Self::ActorRef(actor_ref) => actor_ref.send_message(message, sender),
      | Self::ActorSelection(selection) => selection.send_message(message, sender),
      | Self::Several(routees) => UntakenMessage::new(message, &|| dead_letters.system_tables())
        .lend(|message| Self::send_to_all(routees, message, &sender, dead_letters)),
      | Self::Custom(routee) => routee.send_with_dead_letters(message, sender, dead_letters),
      | Self::NoRoutee => {},
    }
  }

  /// Delivers a clone of `message` to each of `routees` in order, as
  /// `SeveralRoutees.send` does.
  pub(crate) fn send_to_all(routees: &[Self], message: &Message, sender: &ActorRef, dead_letters: &ActorRef) {
    for routee in routees {
      routee.send_with_dead_letters(message.clone(), sender.clone(), dead_letters);
    }
  }
}
