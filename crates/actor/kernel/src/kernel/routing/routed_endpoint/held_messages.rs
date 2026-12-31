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
use crate::kernel::collections::drop_one_by_one::DropOneByOne;
use crate::kernel::message::Message;

/// The messages sent to a router while it makes the queue of its head, starts its
/// routees and runs its initial resize, with their senders, and the router they
/// were sent to.
///
/// Mirrors the queue of the `UnstartedCell` that stands for a router until
/// `RoutedActorCell.start` has returned (`RepointableActorRef.scala:112-133`).
use core::mem;
pub(crate) struct HeldMessages {
  pool: ActorRef,
  messages: DropOneByOne<Vec<(Message, ActorRef)>>,
}

impl HeldMessages {
  /// Starts holding the messages sent to `pool`.
  pub(crate) fn new(pool: ActorRef) -> Self {
    Self { pool, messages: DropOneByOne::default() }
  }

  /// Holds `message` from `sender`.
  pub(crate) fn hold(&mut self, message: Message, sender: ActorRef) {
    self.messages.push((message, sender));
  }

  /// Returns how many messages are held.
  pub(crate) fn len(&self) -> usize {
    self.messages.len()
  }

  /// Returns whether no message is held.
  pub(crate) fn is_empty(&self) -> bool {
    self.messages.is_empty()
  }

  /// Takes the held messages, in the order they were sent, with the pool
  /// they were sent to.
  pub(crate) fn take(&mut self) -> (ActorRef, DropOneByOne<Vec<(Message, ActorRef)>>) {
    (self.pool.clone(), mem::take(&mut self.messages))
  }
}
