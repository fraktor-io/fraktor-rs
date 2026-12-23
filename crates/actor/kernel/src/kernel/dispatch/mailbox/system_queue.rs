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

//! The queue of a mailbox's system messages.

use alloc::{collections::VecDeque, vec::Vec};

use crate::kernel::dispatch::SystemMessage;

#[cfg(test)]
#[path = "system_queue_test.rs"]
mod tests;

/// The system messages of one mailbox, in the order they are handled.
///
/// The first message lies in the queue itself, so an actor whose system
/// messages come one at a time, as its `Create` and its `Terminate` do,
/// allocates nothing to queue them. Pekko's queue allocates nothing either:
/// each message carries the link to the next (`SystemMessage.scala:202-205`).
#[derive(Default)]
pub(crate) struct SystemQueue {
  pub(super) first: Option<SystemMessage>,
  pub(super) rest: VecDeque<SystemMessage>,
}

impl SystemQueue {
  /// Returns whether no message is queued.
  pub(super) fn is_empty(&self) -> bool {
    self.first.is_none() && self.rest.is_empty()
  }

  /// Puts `message` behind every queued one.
  pub(super) fn push_back(&mut self, message: SystemMessage) {
    if self.is_empty() {
      self.first = Some(message);
    } else {
      self.rest.push_back(message);
    }
  }

  /// Puts `message` ahead of every queued one.
  pub(super) fn push_front(&mut self, message: SystemMessage) {
    if let Some(second) = self.first.replace(message) {
      self.rest.push_front(second);
    }
  }

  /// Takes the message to handle next.
  pub(super) fn pop_front(&mut self) -> Option<SystemMessage> {
    self.first.take().or_else(|| self.rest.pop_front())
  }

  /// Puts every message of `later` behind the queued ones, keeping their
  /// order.
  pub(super) fn append(&mut self, mut later: Self) {
    if let Some(message) = later.first.take() {
      self.push_back(message);
    }
    self.rest.append(&mut later.rest);
  }
}

impl From<SystemQueue> for Vec<SystemMessage> {
  fn from(queue: SystemQueue) -> Self {
    queue.first.into_iter().chain(queue.rest).collect()
  }
}
