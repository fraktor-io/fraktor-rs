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

use fraktor_actor_domain::dispatch::mailbox::EmptyReferenceSystemRoute;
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
  dispatch::{
    mailbox::{Refusal, RefusedRoute},
    SystemMessage,
  },
  event,
  executor::FunctionBoundary,
  message::{Envelope, Message, UntakenMessage},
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
    // The handler routes through the shared state, which the executor fills
    // with the event stream's table once the system is built. The routing
    // rules name the handle itself as the processing reference. The handler
    // holds it weakly: a strong link would cycle handle -> function -> handle, and
    // dropping a system would leak the function and the shared routing state with
    // it.
    ActorRef::for_dead_letters(next_actor_id(), root.with_child("deadLetters"), |this| {
      let function = FunctionBoundary::new(move |sender, message| {
        if let Some(dead_letters) = this.upgrade() {
          shared.route_at_dead_letters(message, sender.clone(), &dead_letters);
        }
      });
      DeadLettersEndpoint { function: Arc::new(function), owner }
    })
  }

  /// Builds the route a refused envelope takes (issue #286): the dead
  /// letter rules, run on the sender's thread, as Pekko's dead letter
  /// mailbox and every full queue send `DeadLetter(message, sender, receiver)`
  /// to `deadLetters` from their `enqueue`. The route captures the routing state and the dead
  /// letters handle once, when the system is created, and a routing passes
  /// the handle by reference, so routing one envelope clones no handle of
  /// the executor's and walks no way back. Every mailbox shares it, as
  /// Pekko's stopped cells share the dead letter mailbox.
  ///
  /// The route stays open after the system has terminated, as Pekko's dead
  /// letter mailbox does: a stopped cell keeps it (`AbstractDispatcher.scala:282`)
  /// and its `enqueue` tells `deadLetters`, which publishes whatever the
  /// system's state (`Mailboxes.scala:54-55`, `ActorRef.scala:705-714`, #2017).
  pub(super) fn dead_letter_route(shared: Arc<DeadLettersShared>, dead_letters: ActorRef) -> Arc<RefusedRoute> {
    Arc::from(Box::new(move |envelope: Envelope, refusal: Refusal| {
      let (recipient, message, sender) = envelope.into_parts();
      #[cfg(feature = "test-support")]
      if message.is::<ActorControl>() {
        return;
      }
      if let Some(recipient) = recipient {
        shared.route_undeliverable(message, sender, recipient, refusal, &dead_letters);
      }
    }) as Box<RefusedRoute>)
  }

  /// Routes `message` to dead letters through the shared rules, with the
  /// executor's dead letters handle as the destination of the routing.
  pub(super) fn route_undeliverable(&self, message: Message, sender: ActorRef, recipient: ActorRef, refusal: Refusal) {
    #[cfg(feature = "test-support")]
    if message.is::<ActorControl>() {
      return;
    }
    self.dead_letters_shared.route_undeliverable(message, sender, recipient, refusal, &self.dead_letters);
  }

  /// Routes `message`, told to `empty`, a reference whose path named no actor,
  /// through the shared rules.
  pub(crate) fn route_at_empty(&self, message: Message, sender: ActorRef, empty: ActorRef) {
    self.dead_letters_shared.route_at_empty(message, sender, empty, &self.dead_letters);
  }

  /// Does what Pekko's `EmptyLocalActorRef.sendSystemMessage` does with
  /// `message`, sent to `nobody`: a reference that names no actor, or the dead
  /// letters, which inherit it (`ActorRef.scala:651-654, 665-692, 705-724`). Its
  /// `==` compares the path and the uid (`:181-184`), so two handles of one
  /// missing path are the same reference.
  ///
  /// `tables` are those of the system of `nobody`. A `Watch` is answered also
  /// when they are gone, because the watcher may live in another system. A dead
  /// letter is dropped then, as for an ordinary message.
  pub(crate) fn send_system_to_nobody(tables: Option<&Self>, nobody: &ActorRef, message: SystemMessage) {
    let (is_watchee, is_watcher) = match &message {
      | SystemMessage::Watch { watchee, watcher } => {
        (watchee.compare_to(nobody).is_eq(), watcher.compare_to(nobody).is_eq())
      },
      | _ => (false, false),
    };
    let route = if nobody.is_dead_letters() {
      EmptyReferenceSystemRoute::decide_at_dead_letters(message.closed_kind(), is_watchee, is_watcher)
    } else {
      EmptyReferenceSystemRoute::decide(message.closed_kind(), is_watchee, is_watcher)
    };
    match (route, message) {
      | (EmptyReferenceSystemRoute::ReplyDeathWatchNotification, SystemMessage::Watch { watchee, watcher }) => {
        watcher.send_death_watch_notification(&watchee, false, false);
      },
      | (EmptyReferenceSystemRoute::PublishSuppressedDeadLetter, message) => {
        if let Some(tables) = tables {
          tables.dead_letters_shared.publish_system_at_nobody(message, nobody.clone(), &tables.dead_letters);
        }
      },
      | (EmptyReferenceSystemRoute::Ignore | EmptyReferenceSystemRoute::ReplyDeathWatchNotification, _) => {},
    }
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
  ///
  /// A `message` that is a dead letter, or was made from one, is dropped when the mailbox is
  /// closed: `cleanUp` gives what a stopped actor leaves to the mailbox of the dead letters,
  /// which drops it (`dispatch/Mailbox.scala:422-428`, `dispatch/Mailboxes.scala:69-72`). A full
  /// mailbox does not look at what it refuses (`dispatch/Mailbox.scala:642-650`). A panic of that
  /// drop stays inside, so the messages behind it still reach the dead letters.
  ///
  /// Any other message is held until it is published, and dropped here. A panic of that drop ends
  /// the loop of the caller, and is not logged as the one of a message that somebody sent.
  ///
  /// On a thread that already publishes a dead letter, the message waits in the trampoline. Its
  /// publication drops it then, and contains and logs the panic. So the loop goes on
  /// (`unsubscribed_or_orphan_drop_boundary`, `cleanUpInPublication`).
  pub(super) fn publish_dead_letter(&self, message: Message, sender: ActorRef, recipient: &ActorRef, refusal: Refusal) {
    #[cfg(feature = "test-support")]
    if message.is::<ActorControl>() {
      return;
    }
    let dead_letters = self.dead_letters();
    let message = message.into_refused(&dead_letters);
    if refusal == Refusal::Closed && message.is::<DeadLetter>() {
      return Self::drop_untaken(message, || dead_letters.system_tables());
    }
    let sender = sender.or_dead_letters(|| dead_letters.clone());
    let system = || dead_letters.system_tables();
    let held = UntakenMessage::new(message.clone(), &system);
    let wrapped = DeadLetter::from_message(message, sender.clone(), recipient.clone());
    dead_letters.send_message(Message::new(wrapped), sender);
    held.give_to(drop);
  }
}
