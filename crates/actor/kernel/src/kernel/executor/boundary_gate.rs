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

//! What a handle of no actor knows of the system it belongs to.

use alloc::boxed::Box;

use fraktor_actor_port::sync::RawLock;

use crate::kernel::actor::actor_ref::ActorRef;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::WaitDrivers;
use crate::kernel::execution_host;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, Weak};

#[cfg(test)]
#[path = "boundary_gate_test.rs"]
mod tests;

/// The way into its system of a handle that names no actor of it: a path that
/// resolved to nothing, or a selection.
///
/// What such a handle is sent goes to the dead letter rules of the system on the
/// sender's thread ([`send_to_nobody`](Self::send_to_nobody)), as Pekko's
/// `EmptyLocalActorRef` does (`ActorRef.scala:650-692`). A message for an actor
/// goes straight to its mailbox.
#[derive(Clone)]
pub(crate) struct BoundaryGate {
  /// The contexts whose blocking waits may drive the system, so that a wait
  /// for a reply from a path that resolved to no actor finds them.
  #[cfg(feature = "blocking-api")]
  wait_drivers: Option<Arc<WaitDrivers>>,
  /// The slot that holds the tables of the system behind the gate, once they
  /// exist. Each system has one, so its address is the key of the system.
  owner: Option<Arc<spin::Once<Weak<SharedTables>>>>,
  /// The dead letters of the gate's system, which a message sent without a
  /// sender to a handle behind the gate names as its sender.
  dead_letters: Weak<ActorRef>,
}

impl BoundaryGate {
  /// Creates a gate that leads to no system, so that what it is handed is
  /// dropped.
  pub(crate) const fn detached() -> Self {
    Self {
      #[cfg(feature = "blocking-api")]
      wait_drivers: None,
      owner: None,
      dead_letters: Weak::new(),
    }
  }

  /// The gate, knowing the slot that will hold its system's tables.
  pub(crate) fn with_owner(mut self, owner: Arc<spin::Once<Weak<SharedTables>>>) -> Self {
    self.owner = Some(owner);
    self
  }

  /// Returns the shard key of the system behind the gate, or 0 when the gate
  /// leads to none. The gate keeps the slot that the key names, so no later
  /// system gets the same one while the gate exists.
  pub(crate) fn key(&self) -> usize {
    self.owner.as_ref().map_or(0, |owner| Arc::as_ptr(owner) as usize)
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
  /// when the system is gone. Nobody is left then to log a panic of that drop,
  /// and it stays inside.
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
    match self.system_tables() {
      | Some(tables) => tables.route_at_empty(message, sender, nobody.clone()),
      | None => execution_host::ignore_unwind(|| drop(message)),
    }
  }
}
