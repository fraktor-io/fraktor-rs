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

//! The subscriber set that a broadcaster owns.

use alloc::vec::Vec;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::ActorContext;
use crate::kernel::message::{Message, UntakenMessage};
use crate::kernel::routing::listeners::Subscribe;
use crate::kernel::routing::listeners::Unsubscribe;
use crate::kernel::routing::listeners::WithSubscribers;

use core::any::Any;

#[cfg(test)]
#[path = "subscribers_test.rs"]
mod tests;

/// The actors a broadcaster delivers to, in the order of
/// [`ActorRef::compare_to`].
///
/// Mirrors `org.apache.pekko.routing.Listeners`: a broadcaster mixes the set
/// into itself and chains [`Subscribers::handle_management`] into its own
/// receive so that the management messages update the set. The set holds the
/// actors for the lifetime of the broadcaster; the port keeps no system-wide
/// table and does not watch the actors, so a stopped actor stays until it is
/// removed.
///
/// Pekko keeps the listeners in a `TreeSet[ActorRef]`, so the walk of
/// [`WithSubscribers`] and the deliveries of [`Subscribers::broadcast`] follow
/// `ActorRef.compareTo`, and two references that compare equal are one
/// listener. The set keeps its actors sorted by that order.
pub struct Subscribers {
  actors: Vec<ActorRef>,
}

impl Subscribers {
  /// Creates an empty subscriber set.
  pub fn new() -> Self {
    Self { actors: Vec::new() }
  }

  /// Handles one management message and reports whether the message was one.
  ///
  /// Returns `true` when `message` is a management message (a [`Subscribe`],
  /// [`Unsubscribe`], or [`WithSubscribers`]); the caller then stops handling the
  /// message. The return value says only that the message was recognized and
  /// consumed as management traffic, not that the set changed: a duplicate
  /// [`Subscribe`] or an [`Unsubscribe`] for an absent actor still returns
  /// `true`. Returns `false` for any other message, which the caller handles as
  /// its own traffic.
  pub fn handle_management(&mut self, message: &Message) -> bool {
    if let Some(subscribe) = message.downcast_ref::<Subscribe>() {
      self.add(subscribe.actor().clone());
      return true;
    }
    if let Some(unsubscribe) = message.downcast_ref::<Unsubscribe>() {
      self.remove(unsubscribe.actor());
      return true;
    }
    if let Some(with_subscribers) = message.downcast_ref::<WithSubscribers>() {
      self.for_each(with_subscribers);
      return true;
    }
    false
  }

  /// Delivers `message` to every current subscriber.
  ///
  /// Mirrors `Listeners.gossip`: each subscriber receives the message once and
  /// the broadcaster is the sender, as Pekko's `implicit self` names the
  /// enclosing actor when `gossip` runs inside it. The message is built once
  /// and cloned per subscriber so every delivery shares one payload.
  pub fn broadcast<M>(&self, message: M, context: &mut ActorContext<'_>)
  where
    M: Any + Send + Sync,
  {
    self.broadcast_with_sender(message, context.self_ref());
  }

  /// Delivers `message` to every current subscriber using an explicit `sender`.
  ///
  /// Mirrors `Listeners.gossip(msg)(implicit sender)` when the caller supplies
  /// a sender other than the broadcaster itself (including `dead_letters` for
  /// Pekko's `Actor.noSender`).
  ///
  /// The message is dropped behind the subscribers when none of them keeps it.
  /// When that drop panics, the system of `sender` logs it, and the caller goes
  /// on. The panic of a subscriber still reaches the caller.
  pub fn broadcast_with_sender<M>(&self, message: M, sender: ActorRef)
  where
    M: Any + Send + Sync,
  {
    UntakenMessage::new(Message::new(message), &|| sender.system_tables()).lend(|message| {
      for actor in &self.actors {
        actor.tell(message.clone(), sender.clone());
      }
    });
  }

  fn add(&mut self, actor: ActorRef) {
    if let Err(index) = self.actors.binary_search_by(|existing| existing.compare_to(&actor)) {
      self.actors.insert(index, actor);
    }
  }

  fn remove(&mut self, actor: &ActorRef) {
    if let Ok(index) = self.actors.binary_search_by(|existing| existing.compare_to(actor)) {
      self.actors.remove(index);
    }
  }

  fn for_each(&self, with_subscribers: &WithSubscribers) {
    for actor in &self.actors {
      with_subscribers.apply(actor);
    }
  }
}

impl Default for Subscribers {
  fn default() -> Self {
    Self::new()
  }
}
