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

//! The messages that an actor is done with and that the kernel has yet to drop.

use alloc::{boxed::Box, collections::VecDeque};

use crate::kernel::{drop_one_by_one::DropOneByOne, message::Message};

/// The messages that an actor is done with, oldest first.
///
/// The drop of a message is code of the user that may panic, and a second panic
/// that leaves a drop while the first one unwinds aborts the process. So whoever
/// can report a panic takes the messages one by one with [`pop`](Self::pop), and
/// the drop of the list keeps the panics of the messages it still has inside.
///
/// The list is one pointer in size (8 B and not 32 B), and is allocated with its first message. Most
/// actors never have one.
#[derive(Default)]
pub(crate) struct DiscardedMessages(Option<Box<DropOneByOne<VecDeque<Message>>>>);

impl DiscardedMessages {
  /// Adds `message`, which the actor is done with.
  pub(crate) fn push(&mut self, message: Message) {
    self.0.get_or_insert_default().push_back(message);
  }

  /// Takes the oldest message for the caller to drop.
  #[inline]
  pub(crate) fn pop(&mut self) -> Option<Message> {
    self.0.as_mut()?.pop_front()
  }

  /// Drops the messages one by one. A panic leaves the ones behind it in the list.
  #[inline]
  pub(crate) fn drop_each(&mut self) {
    while let Some(message) = self.pop() {
      drop(message);
    }
  }
}
