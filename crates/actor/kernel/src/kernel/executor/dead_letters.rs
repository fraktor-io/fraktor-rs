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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The dead letters handle and the routing of undeliverable messages for [`SharedTables`].

use alloc::boxed::Box;
use core::any::TypeId;

use fraktor_actor_port::DeadLetterTrampoline;

use super::executor_value::SharedTables;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorControl;
use crate::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::{next_actor_id, ActorRef, DeadLettersEndpoint},
    dead_letter::{DeadLetter, DeadLettersShared},
  },
  event, executor,
  message::{Envelope, Message},
  sync::{Arc, Weak},
};

mod listener;

impl SharedTables {
  /// Installs the trampoline the dead letter routing rules publish
  /// through, replacing the kernel's own trampoline the executor was
  /// created with.
  pub(crate) fn set_dead_letter_trampoline(&self, trampoline: Arc<dyn DeadLetterTrampoline>) {
    self.dead_letters_shared.set_dead_letter_trampoline(trampoline);
  }

  /// Returns the handle that absorbs messages which no actor takes.
  pub(crate) fn dead_letters(&self) -> ActorRef {
    self.dead_letters.as_ref().clone()
  }

  /// Returns a non-owning handle to the dead letters handle of the system,
  /// for the system handles to read it without borrowing the executor.
  pub(crate) fn dead_letters_weak(&self) -> Weak<ActorRef> {
    Arc::downgrade(&self.dead_letters)
  }

  pub(super) fn create_dead_letters(
    root: &ActorPath,
    shared: Arc<DeadLettersShared>,
    owner: Arc<spin::Once<Weak<SharedTables>>>,
  ) -> ActorRef {
    let id = next_actor_id();
    let path = root.with_child("deadLetters");
    let path_in_handler = path.clone();
    // The handler routes through the shared state, which the executor fills
    // with the event stream's table once the system is built. The routing
    // rules name the handle itself as the processing reference, so the
    // handler rebuilds it from the identifier, the path, and the endpoint.
    // The endpoint is held weakly: a strong link would cycle handle ->
    // boundary -> handler -> handle, and dropping a system would leak the
    // boundary, the handler, and the shared routing state with it. A path
    // shares its elements, so rebuilding the handle for one message copies
    // no text.
    let endpoint = Arc::new_cyclic(|this: &Weak<DeadLettersEndpoint>| {
      let this = this.clone();
      let handler = Arc::from(Box::new(move |sender: &ActorRef, message: Message| {
        if let Some(endpoint) = this.upgrade() {
          let dead_letters = ActorRef::for_dead_letters(id, path_in_handler.clone(), endpoint);
          shared.route_at_dead_letters(message, sender.clone(), &dead_letters);
        }
      }) as Box<dyn Fn(&ActorRef, Message) + Send + Sync>);
      let boundary = Arc::from(Box::new(executor::FunctionBoundary::new(handler)) as Box<dyn executor::ShardBoundary>);
      DeadLettersEndpoint { boundary, owner }
    });
    ActorRef::for_dead_letters(id, path, endpoint)
  }

  /// Builds the route a refused envelope takes (issue #286): the dead
  /// letter rules, run on the sender's thread, as Pekko's dead letter
  /// mailbox sends `DeadLetter(message, sender, receiver)` to `deadLetters`
  /// from its `enqueue`. The route captures the routing state and the dead
  /// letters handle once, when the system is created, and a routing passes
  /// the handle by reference, so routing one envelope clones no handle of
  /// the executor's and walks no way back. Every mailbox shares it, as
  /// Pekko's stopped cells share the dead letter mailbox.
  ///
  /// The route stays open after the system has terminated, as Pekko's dead
  /// letter mailbox does: a stopped cell keeps it (`AbstractDispatcher.scala:282`)
  /// and its `enqueue` tells `deadLetters`, which publishes whatever the
  /// system's state (`Mailboxes.scala:54-55`, `ActorRef.scala:705-714`, #2017).
  pub(super) fn dead_letter_route(
    shared: Arc<DeadLettersShared>,
    dead_letters: ActorRef,
  ) -> Arc<dyn Fn(Envelope) + Send + Sync> {
    Arc::from(Box::new(move |envelope: Envelope| {
      let (recipient, message, sender) = envelope.into_parts();
      #[cfg(feature = "test-support")]
      if message.is::<ActorControl>() {
        return;
      }
      if let Some(recipient) = recipient {
        shared.route_undeliverable(message, sender, recipient, &dead_letters);
      }
    }) as Box<dyn Fn(Envelope) + Send + Sync>)
  }

  /// Routes `message` to dead letters through the shared rules, with the
  /// executor's dead letters handle as the destination of the routing.
  pub(super) fn route_undeliverable(&self, message: Message, sender: ActorRef, recipient: ActorRef) {
    #[cfg(feature = "test-support")]
    if message.is::<ActorControl>() {
      return;
    }
    self.dead_letters_shared.route_undeliverable(message, sender, recipient, &self.dead_letters);
  }

  /// Routes `message`, told to `empty`, a reference whose path named no actor,
  /// through the shared rules.
  pub(crate) fn route_at_empty(&self, message: Message, sender: ActorRef, empty: ActorRef) {
    #[cfg(feature = "test-support")]
    if message.is::<ActorControl>() {
      return;
    }
    self.dead_letters_shared.route_at_empty(message, sender, empty, &self.dead_letters);
  }

  /// Records the subscription table the dead letter routing rules publish
  /// to, once the system has built its event stream.
  pub(crate) fn set_dead_letter_bus(&self, bus: event::EventStreamBusWeak) {
    self.dead_letters_shared.set_bus(bus);
  }

  /// Registers a payload type for dead letter suppression.
  ///
  /// Mirrors the run-time half of Pekko's `DeadLetterSuppression` marker:
  /// Rust cannot test trait membership at run time, so the system records
  /// the type's identity here.
  pub(crate) fn register_dead_letter_suppression(&self, id: TypeId) {
    self.dead_letters_shared.register_suppression(id);
  }

  /// Returns the (mailbox, stash) capacities resolved for `owner` when
  /// it was spawned, both unlimited when no definition applied.
  /// Publishes a [`DeadLetter`] for `message` on the event stream and
  /// hands the message to the dead letters handle.
  pub(super) fn publish_dead_letter(&self, message: Message, sender: ActorRef, recipient: &ActorRef) {
    #[cfg(feature = "test-support")]
    if message.is::<ActorControl>() {
      return;
    }
    let wrapped = DeadLetter::from_message(message, sender.clone(), recipient.clone());
    let dead_letters = self.dead_letters();
    dead_letters.send_message(Message::new(wrapped), sender);
  }
}
