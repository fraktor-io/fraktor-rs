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

//! Destinations borrowed or owned by a routing decision.

use fraktor_actor_domain::routing::{SelectedRouteeShape, SelectedRouteeVerdict};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::{Message, UntakenMessage};
use crate::kernel::routing::Routee;
use crate::kernel::sync::Arc;

/// A destination chosen by [`RoutingLogic::select`](crate::kernel::routing::RoutingLogic::select).
///
/// A selection can borrow from the router's current routees. Logic that builds
/// a new destination or takes a snapshot for later delivery can return [`Self::Owned`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SelectedRoutee<'a> {
  /// No destination was selected.
  None,
  /// One destination in the input slice.
  One(&'a Routee),
  /// A slice of destinations to visit in order.
  Several(&'a [Routee]),
  /// A destination owned by the selection.
  Owned(Routee),
}

impl SelectedRoutee<'_> {
  /// Delivers the message directly, dropping it if there is no destination.
  /// When nobody keeps the message and its drop panics, the system of `sender`
  /// logs that, and the caller goes on. The panic of a routee still reaches the
  /// caller.
  pub fn send(&self, message: Message, sender: ActorRef) {
    self.deliver(message, sender, ActorRef::system_tables, Routee::send);
  }

  pub(crate) fn send_with_dead_letters(&self, message: Message, sender: ActorRef, dead_letters: &ActorRef) {
    self.deliver(
      message,
      sender,
      |_| dead_letters.system_tables(),
      |routee, message, sender| routee.send_with_dead_letters(message, sender, dead_letters),
    );
  }

  /// Gives `message` to the destination through `send`, or drops it, and finds the system that logs a
  /// failed drop through the sender. Several destinations get a handle each, and the one that stays here
  /// goes behind them, also when one of them panics.
  fn deliver(
    &self,
    message: Message,
    sender: ActorRef,
    system: impl Fn(&ActorRef) -> Option<Arc<SharedTables>>,
    send: impl Fn(&Routee, Message, ActorRef),
  ) {
    match self {
      | Self::None => SharedTables::drop_untaken(message, || system(&sender)),
      | Self::One(routee) => send(routee, message, sender),
      | Self::Several(routees) => UntakenMessage::new(message, &|| system(&sender)).lend(|message| {
        for routee in *routees {
          send(routee, message.clone(), sender.clone());
        }
      }),
      | Self::Owned(routee) => send(routee, message, sender),
    }
  }

  /// Takes ownership of the destination, cloning only borrowed routees.
  #[must_use]
  pub fn into_routee(self) -> Routee {
    match self {
      | Self::None => Routee::NoRoutee,
      | Self::One(routee) => routee.clone(),
      | Self::Several(routees) => Routee::Several(DropOneByOne(routees.to_vec())),
      | Self::Owned(routee) => routee,
    }
  }

  /// Maps this runtime selection to its pure domain shape.
  fn shape(&self) -> SelectedRouteeShape {
    match self {
      | Self::None => SelectedRouteeShape::Absent,
      | Self::One(routee) => SelectedRouteeShape::Borrowed { is_no_routee: matches!(routee, Routee::NoRoutee) },
      | Self::Several(routees) => SelectedRouteeShape::Several { len: routees.len() },
      | Self::Owned(routee) => SelectedRouteeShape::Owned { is_no_routee: matches!(routee, Routee::NoRoutee) },
    }
  }

  /// Classifies this selection into its routing delivery verdict via
  /// [`SelectedRouteeVerdict`].
  #[must_use]
  pub(crate) fn verdict(&self) -> SelectedRouteeVerdict {
    SelectedRouteeVerdict::classify(self.shape())
  }

  /// Returns whether the router should forward the message to dead letters.
  ///
  /// An empty group still represents a broadcast to zero destinations.
  #[must_use]
  pub fn is_no_routee(&self) -> bool {
    self.verdict().is_no_routee()
  }
}
