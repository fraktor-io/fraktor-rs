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

//! The library's own check before it posts to a system's shard boundary.

use alloc::boxed::Box;

use fraktor_actor_kernel_domain::dispatch::mailbox::EmptyReferenceSystemRoute;
use fraktor_actor_port::sync::RawLock;
use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::actor::actor_ref::ActorRef;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::WaitDrivers;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::executor::{SettleAttention, ShardBoundary, SharedTables};
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, Weak};

#[cfg(test)]
#[path = "boundary_gate_test.rs"]
mod tests;

/// Whether a system still hands envelopes to the shard boundary it was
/// created with.
///
/// The gate closes when the system terminates, before the system asks the
/// boundary to close. A handle of a terminated system then sends what it
/// would post to the system's dead letters on the sender's thread, as Pekko
/// sends a message for a terminated system to dead letters (#2017), and
/// never to the boundary, whatever the boundary's own `close` did: a custom
/// boundary whose `close` panics would otherwise keep the envelopes, and the
/// handles in them, with no driver left to take them.
#[derive(Clone)]
pub(crate) struct BoundaryGate {
  closed: Arc<AtomicBool>,
  /// The contexts whose blocking waits may drive the system, so that a wait
  /// for a reply from a handle behind the gate (a guardian, or a path that
  /// resolved to no actor) finds them.
  #[cfg(feature = "blocking-api")]
  wait_drivers: Option<Arc<WaitDrivers>>,
  /// The tables of the system behind the gate, once they exist.
  owner: Option<Arc<spin::Once<Weak<SharedTables>>>>,
  /// Whether a caller sleeps until the end of the system has moved on.
  attention: Option<Arc<SettleAttention>>,
  /// The dead letters of the gate's system, which a message sent without a
  /// sender to a handle behind the gate names as its sender.
  dead_letters: Weak<ActorRef>,
}

impl BoundaryGate {
  /// Creates a gate that reads `closed`, the flag the system raises when it
  /// terminates.
  pub(crate) const fn new(closed: Arc<AtomicBool>) -> Self {
    Self {
      closed,
      #[cfg(feature = "blocking-api")]
      wait_drivers: None,
      owner: None,
      attention: None,
      dead_letters: Weak::new(),
    }
  }

  /// Creates a gate that is already closed, dropping every post.
  pub(crate) fn closed() -> Self {
    Self::new(Arc::new(AtomicBool::new(true)))
  }

  /// The gate, knowing the slot that will hold its system's tables.
  pub(crate) fn with_owner(mut self, owner: Arc<spin::Once<Weak<SharedTables>>>) -> Self {
    self.owner = Some(owner);
    self
  }

  /// The gate, knowing where its system announces the callers that wait for
  /// its end.
  pub(crate) fn with_attention(mut self, attention: Arc<SettleAttention>) -> Self {
    self.attention = Some(attention);
    self
  }

  /// Returns the tables of the system behind the gate, while it exists.
  pub(crate) fn system_tables(&self) -> Option<Arc<SharedTables>> {
    self.owner.as_ref()?.get()?.upgrade()
  }

  /// Makes a lock with the factory of the system behind the gate, while the
  /// system exists.
  pub(crate) fn new_lock(&self) -> Option<Box<dyn RawLock>> {
    self.system_tables().map(|tables| tables.locks.new_lock())
  }

  /// The gate, knowing the contexts whose blocking waits may drive its
  /// system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn with_wait_drivers(mut self, wait_drivers: Arc<WaitDrivers>) -> Self {
    self.wait_drivers = Some(wait_drivers);
    self
  }

  /// Returns the contexts whose blocking waits may drive the gate's system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn wait_drivers(&self) -> Option<Arc<WaitDrivers>> {
    self.wait_drivers.clone()
  }

  /// The gate, knowing the dead letters of its system.
  pub(crate) fn with_dead_letters(mut self, dead_letters: Weak<ActorRef>) -> Self {
    self.dead_letters = dead_letters;
    self
  }

  /// Returns the dead letters of the gate's system, or `None` once the system
  /// is gone or when none was installed.
  pub(crate) fn dead_letters(&self) -> Option<ActorRef> {
    self.dead_letters.upgrade().map(|dead_letters| dead_letters.as_ref().clone())
  }

  /// Hands `message`, told to `nobody`, a reference that names no actor, to
  /// the dead letter rules of the system on the sender's thread, and drops it
  /// when the system is gone.
  ///
  /// The rules publish through the system's trampoline, as for a message to a
  /// stopped actor. With the kernel's own, a `DeadLetter` that meets a
  /// publication of another thread is published by that thread, maybe after
  /// this returns (see [`ActorRef::tell`]).
  ///
  /// Pekko's `EmptyLocalActorRef` publishes the `DeadLetter` at the send
  /// (`ActorRef.scala:650-692`) and does not ask whether the system has
  /// terminated, so this does not read the gate.
  pub(crate) fn send_to_nobody(&self, nobody: &ActorRef, message: Message, sender: ActorRef) {
    if let Some(tables) = self.system_tables() {
      tables.route_at_empty(message, sender, nobody.clone());
    }
  }

  /// Does what Pekko's `EmptyLocalActorRef.sendSystemMessage` does with
  /// `message`, sent to `nobody`, a reference that names no actor
  /// (`ActorRef.scala:651-654, 665-692`). Its `==` compares the path and the uid
  /// (`:181-184`), so two handles of one missing path are the same reference.
  ///
  /// A `Watch` is answered also when the system is gone, because the watcher
  /// may live in another one. A dead letter is dropped then, as for an ordinary
  /// message.
  pub(crate) fn send_system_to_nobody(&self, nobody: &ActorRef, message: SystemMessage) {
    let (is_watchee, is_watcher) = match &message {
      | SystemMessage::Watch { watchee, watcher } => {
        (watchee.compare_to(nobody).is_eq(), watcher.compare_to(nobody).is_eq())
      },
      | _ => (false, false),
    };
    match (EmptyReferenceSystemRoute::decide(message.closed_kind(), is_watchee, is_watcher), message) {
      | (EmptyReferenceSystemRoute::ReplyDeathWatchNotification, SystemMessage::Watch { watchee, watcher }) => {
        watcher.send_death_watch_notification(&watchee, false, false);
      },
      | (EmptyReferenceSystemRoute::PublishSuppressedDeadLetter, message) => {
        if let Some(tables) = self.system_tables() {
          tables.publish_system_at_empty(message, nobody.clone());
        }
      },
      | (EmptyReferenceSystemRoute::Ignore | EmptyReferenceSystemRoute::ReplyDeathWatchNotification, _) => {},
    }
  }

  /// Posts `envelope` to `boundary` while the system runs. Once the system
  /// has terminated, it routes the envelope through the system's dead letter
  /// rules instead, and drops it when the system's tables are gone.
  ///
  /// A system whose default dispatcher has an executor takes the envelope
  /// into the list its pool runs, and the boundary never holds it: a pool
  /// thread polls no boundary while the system runs, so an envelope put there
  /// waited for a caller to drive the system (#2395).
  ///
  /// A caller that waits for the end takes what is posted off the boundary, so
  /// a post wakes it (#2480).
  pub(crate) fn post(&self, boundary: &dyn ShardBoundary, envelope: Envelope) {
    if self.closed.load(Ordering::SeqCst) {
      match self.system_tables() {
        | Some(tables) => tables.route_to_dead_letters(envelope),
        | None => drop(envelope),
      }
      return;
    }
    let left = match self.system_tables() {
      | Some(tables) => tables.deliver_on_pool(envelope),
      | None => Some(envelope),
    };
    let Some(envelope) = left else {
      return;
    };
    boundary.post(envelope);
    if self.attention.as_ref().is_some_and(|attention| attention.has_sleepers_after_a_post()) {
      if let Some(tables) = self.system_tables() {
        tables.wake_waiters();
      }
    }
  }
}
