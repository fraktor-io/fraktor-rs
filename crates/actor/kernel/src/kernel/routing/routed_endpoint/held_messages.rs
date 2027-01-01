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

//! The messages a router holds while it starts.

use alloc::vec::Vec;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::message::Message;

/// The messages sent to a router before its start is over, with their senders, and the
/// router they were sent to: what comes before its parent starts it, and what comes while it
/// makes the queue of its head, starts its routees and runs its initial resize.
///
/// Mirrors the queue of the `UnstartedCell` that stands for a router until
/// `RoutedActorCell.start` has returned (`RepointableActorRef.scala:112-133`).
use core::mem;
pub(crate) struct HeldMessages {
  pool: ActorRef,
  messages: DropOneByOne<Vec<(Message, ActorRef)>>,
  /// How many system messages lie on the list of the head without a run.
  system_sends: usize,
}

/// What [`HeldMessages::take`] gives the start to hand on.
pub(crate) struct HeldBatch {
  /// The router that everything was sent to.
  pub(crate) pool: ActorRef,
  /// How many system messages wait for a run of the head.
  pub(crate) system_sends: usize,
  /// The messages with their senders, in the order they were sent.
  pub(crate) messages: DropOneByOne<Vec<(Message, ActorRef)>>,
}

impl HeldMessages {
  /// Starts holding the messages sent to `pool`.
  pub(crate) fn new(pool: ActorRef) -> Self {
    Self { pool, messages: DropOneByOne::default(), system_sends: 0 }
  }

  /// Holds `message` from `sender`.
  pub(crate) fn hold(&mut self, message: Message, sender: ActorRef) {
    self.messages.push((message, sender));
  }

  /// Leaves the run for a system message, which is on the list of the head, to the start.
  pub(crate) fn leave_system_send(&mut self) {
    self.system_sends += 1;
  }

  /// Returns how many messages are held.
  pub(crate) fn len(&self) -> usize {
    self.messages.len()
  }

  /// Returns whether the start has nothing to hand on.
  pub(crate) fn is_empty(&self) -> bool {
    self.messages.is_empty() && self.system_sends == 0
  }

  /// Takes all that the start has to hand on.
  pub(crate) fn take(&mut self) -> HeldBatch {
    let (messages, system_sends) = (mem::take(&mut self.messages), mem::take(&mut self.system_sends));
    HeldBatch { pool: self.pool.clone(), system_sends, messages }
  }
}
