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

//! The system messages a mailbox run takes at once.

use alloc::collections::VecDeque;
use core::mem;

use crate::kernel::dispatch::SystemMessage;

/// The system messages a run takes from a mailbox at once: none, one kept
/// without its queue's buffer, or the whole queue.
pub(crate) enum SystemBatch {
  /// No system message.
  Empty,
  /// One message, taken out of a queue whose buffer stays with the mailbox.
  Single(Option<SystemMessage>),
  /// The whole queue.
  Batch(VecDeque<SystemMessage>),
}

impl SystemBatch {
  /// Returns whether no message is left.
  pub(crate) fn is_empty(&self) -> bool {
    match self {
      | Self::Empty => true,
      | Self::Single(message) => message.is_none(),
      | Self::Batch(batch) => batch.is_empty(),
    }
  }

  /// Takes the next message.
  pub(crate) fn pop_front(&mut self) -> Option<SystemMessage> {
    match self {
      | Self::Empty => None,
      | Self::Single(message) => message.take(),
      | Self::Batch(batch) => batch.pop_front(),
    }
  }

  /// Takes the messages not handled yet, in order.
  pub(crate) fn take_tail(&mut self) -> VecDeque<SystemMessage> {
    match self {
      | Self::Empty => VecDeque::new(),
      | Self::Single(message) => {
        let mut tail = VecDeque::new();
        if let Some(message) = message.take() {
          tail.push_back(message);
        }
        tail
      },
      | Self::Batch(batch) => mem::take(batch),
    }
  }
}
