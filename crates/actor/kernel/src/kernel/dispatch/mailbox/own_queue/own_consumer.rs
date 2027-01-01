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

//! The consumer's half of a mailbox's own queue.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;

use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::message::Envelope;
use crate::kernel::sync::atomic_list::ListNode;
use crate::kernel::sync::Arc;

use super::own_shared::OwnShared;

/// The one consumer of an [`OwnQueue`](super::OwnQueue), with a buffer that nobody else reaches.
///
/// It sits beside the actor in the slot of the mailbox, so the run that has the actor has
/// it too, and hands an envelope out without a lock. Pekko's queue for one consumer
/// likewise leaves its tail to the consumer (`AbstractNodeQueue.java:167-188`).
///
/// Whoever ends up with it once the mailbox has closed takes [the rest](Self::into_rest)
/// to dead letters.
pub(crate) struct OwnConsumer {
  shared: Arc<OwnShared>,
  buffer: DropOneByOne<VecDeque<Box<ListNode<Envelope>>>>,
  /// What the consumer has taken off the lists.
  moved: usize,
}

/// The list that a dequeue takes.
#[derive(Clone, Copy)]
pub(super) enum Source {
  Front,
  Incoming,
}

impl OwnConsumer {
  pub(super) fn new(shared: Arc<OwnShared>) -> Self {
    Self { shared, buffer: DropOneByOne(VecDeque::new()), moved: 0 }
  }

  /// Takes the first envelope: an unstashed one, the first of the buffer, or, once that
  /// is empty, the first that senders have pushed.
  pub(crate) fn dequeue(&mut self) -> Option<Envelope> {
    let Some(source) = self.announce() else {
      return if self.buffer.is_empty() { None } else { self.settle() };
    };
    self.take(source);
    let first = self.settle();
    self.publish_moved();
    first
  }

  /// The first step of a dequeue that takes a list: says so to those who look.
  pub(super) fn announce(&mut self) -> Option<Source> {
    let source = if self.shared.has_front() {
      Source::Front
    } else if self.buffer.is_empty() && self.shared.has_incoming() {
      Source::Incoming
    } else {
      return None;
    };
    self.shared.announce(self.buffer.len());
    Some(source)
  }

  /// The second step: moves the list into the buffer. A close may have emptied it.
  pub(super) fn take(&mut self, source: Source) {
    let before = self.buffer.len();
    match source {
      | Source::Front => {
        for mut envelopes in self.shared.take_front() {
          while let Some(envelope) = envelopes.pop() {
            self.buffer.push_front(ListNode::new(envelope));
          }
        }
      },
      | Source::Incoming => {
        for node in self.shared.take_incoming() {
          self.buffer.push_front(node);
        }
        // The latest came first, and went ahead of what was there.
        let taken = self.buffer.len() - before;
        self.buffer.rotate_left(taken);
      },
    }
    self.moved = self.moved.wrapping_add(self.buffer.len() - before);
  }

  /// The third step, or the only one of a dequeue from the buffer: takes the first
  /// envelope and publishes how many are left.
  pub(super) fn settle(&mut self) -> Option<Envelope> {
    let first = self.buffer.pop_front();
    self.shared.publish_buffered(self.buffer.len());
    first.map(|node| node.value)
  }

  /// The last step of a dequeue that took a list.
  pub(super) fn publish_moved(&self) {
    self.shared.publish_moved(self.moved);
  }

  /// Returns what is left in the buffer, in order, once the mailbox has closed.
  pub(crate) fn into_rest(self) -> Vec<Envelope> {
    self.shared.publish_buffered(0);
    self.buffer.into_iter().map(|node| node.value).collect()
  }
}
