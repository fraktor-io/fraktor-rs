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

use alloc::collections::VecDeque;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::message::Message;
use crate::kernel::user_value::UserValue;

/// A router, with the messages sent to it while it starts and their senders.
pub(crate) struct HeldMessages {
  pool: ActorRef,
  messages: DropOneByOne<VecDeque<(Message, ActorRef)>>,
  /// How many system messages lie on the list of the head without a run.
  system_sends: usize,
}

/// What the start hands on next.
pub(crate) enum HandOn {
  /// The run of the head for a system message, which is on its list.
  SystemSend,
  /// A message and its sender.
  Message(UserValue<Message>, ActorRef),
}

impl HeldMessages {
  /// Starts holding the messages sent to `pool`.
  pub(crate) fn new(pool: ActorRef) -> Self {
    Self { pool, messages: DropOneByOne::default(), system_sends: 0 }
  }

  /// Returns the router that everything was sent to.
  pub(crate) const fn pool(&self) -> &ActorRef {
    &self.pool
  }

  /// Returns how many system messages wait for a run of the head.
  pub(crate) const fn system_sends(&self) -> usize {
    self.system_sends
  }

  /// Holds `message` from `sender`.
  pub(crate) fn hold(&mut self, message: Message, sender: ActorRef) {
    self.messages.push_back((message, sender));
  }

  /// Leaves the run for a system message, which is on the list of the head, to the start.
  pub(crate) fn leave_system_send(&mut self) {
    self.system_sends += 1;
  }

  /// Returns how many messages are held.
  pub(crate) fn len(&self) -> usize {
    self.messages.len()
  }

  /// Takes the one thing that the start hands on next, and the router it is for. A system message goes
  /// ahead of every message, also one that came while the message before was sent
  /// (`RepointableActorRef.scala:224-250`).
  pub(crate) fn take_next(&mut self) -> Option<(ActorRef, HandOn)> {
    let next = if self.system_sends > 0 {
      self.system_sends -= 1;
      HandOn::SystemSend
    } else {
      let (message, sender) = self.messages.pop_front()?;
      HandOn::Message(UserValue::new(message), sender)
    };
    Some((self.pool.clone(), next))
  }

  /// Takes the messages with their senders, in the order they were sent.
  pub(crate) fn into_messages(self) -> DropOneByOne<VecDeque<(Message, ActorRef)>> {
    self.messages
  }
}
