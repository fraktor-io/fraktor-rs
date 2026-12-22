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

//! Immutable router value pairing a [`RoutingLogic`] with its current routees.

use alloc::vec::Vec;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::Message;
use crate::kernel::routing::consistent_hashing::ConsistentHashableEnvelope;
use crate::kernel::routing::Broadcast;
use crate::kernel::routing::Routee;
use crate::kernel::routing::RoutingLogic;
use crate::kernel::sync::Arc;

/// Pairs a [`RoutingLogic`] with the current slice of [`Routee`] destinations.
///
/// Mirrors `org.apache.pekko.routing.Router`. Unlike Pekko's `Router.route`,
/// which derives `deadLetters` from an `InternalActorRef` sender, this `no_std`
/// port accepts `dead_letters` explicitly so empty-pool deliveries forward to
/// the system's dead letters without requiring a downcast on `sender`.
#[derive(Clone)]
pub struct Router {
  logic: Arc<dyn RoutingLogic>,
  routees: Vec<Routee>,
}

impl Router {
  /// Creates a `Router` with the given `logic` and initial `routees`.
  pub fn new(logic: Arc<dyn RoutingLogic>, routees: Vec<Routee>) -> Self {
    Self { logic, routees }
  }

  /// Returns the routing logic used by this router.
  pub fn logic(&self) -> &Arc<dyn RoutingLogic> {
    &self.logic
  }

  /// Returns the current routees of this router.
  pub fn routees(&self) -> &[Routee] {
    &self.routees
  }

  /// Returns a new `Router` with the same logic and `routees` replacing the
  /// current routee list.
  pub fn with_routees(&self, routees: Vec<Routee>) -> Self {
    Self { logic: Arc::clone(&self.logic), routees }
  }

  /// Returns a new `Router` with `routee` appended.
  pub fn add_routee(&self, routee: Routee) -> Self {
    let mut routees = self.routees.clone();
    routees.push(routee);
    Self { logic: Arc::clone(&self.logic), routees }
  }

  /// Returns a new `Router` with all entries equal to `routee` removed.
  pub fn remove_routee(&self, routee: &Routee) -> Self {
    let mut routees = self.routees.clone();
    routees.retain(|candidate| candidate != routee);
    Self { logic: Arc::clone(&self.logic), routees }
  }

  /// Routes `message` from `sender` according to this router's logic.
  ///
  /// Mirrors `Router.route`: a [`Broadcast`] envelope unwraps its payload and
  /// delivers to `Routee::Several(routees)` directly (which silently drops when
  /// `routees` is empty), whereas any other message is selected via `logic` and
  /// forwarded to `dead_letters` when selection yields [`Routee::NoRoutee`].
  pub fn route(&self, message: Message, sender: ActorRef, dead_letters: &ActorRef) {
    let (target, unwrapped, forward_empty_to_dead_letters) = self.select_delivery(message);
    Self::deliver(target, unwrapped, sender, dead_letters, forward_empty_to_dead_letters);
  }

  /// Selects the target [`Routee`] and unwraps router envelopes without
  /// performing any send, so callers holding a lock can release it first.
  pub(crate) fn select_delivery(&self, message: Message) -> (Routee, Message, bool) {
    if let Some(broadcast) = message.downcast_ref::<Broadcast>() {
      return (Routee::Several(self.routees.clone()), broadcast.message().clone(), false);
    }
    let target = self.logic.select(&message, &self.routees);
    let unwrapped = Self::unwrap(message);
    (target, unwrapped, true)
  }

  /// Delivers a selection after the caller releases the router lock.
  pub(crate) fn deliver(
    target: Routee,
    message: Message,
    sender: ActorRef,
    dead_letters: &ActorRef,
    report_empty: bool,
  ) {
    match target {
      | Routee::NoRoutee if report_empty => dead_letters.send_message(message, sender),
      | routee => routee.send_with_dead_letters(message, sender, dead_letters),
    }
  }

  fn unwrap(message: Message) -> Message {
    if let Some(broadcast) = message.downcast_ref::<Broadcast>() {
      return broadcast.message().clone();
    }
    if let Some(envelope) = message.downcast_ref::<ConsistentHashableEnvelope>() {
      return envelope.message().clone();
    }
    message
  }
}
