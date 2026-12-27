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

//! The senders' half of a mailbox's own queue.

use alloc::boxed::Box;
use alloc::vec::Vec;

use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;

use super::own_shared::OwnShared;
use super::OwnConsumer;

#[cfg(test)]
#[path = "own_queue_value_test.rs"]
mod tests;

/// The default queue of a mailbox that shares it with nobody: many senders and one
/// consumer, without a lock.
///
/// Pekko's `MessageQueue` promises no more than that ("N producers and 1 consumer",
/// `Mailbox.scala:374`), and a queue that several may read says so with
/// `MultipleConsumerSemantics` (`Mailbox.scala:533`). Here the
/// [`MessageQueue`](crate::kernel::dispatch::message_queue::MessageQueue) trait is the
/// contract for several consumers. This queue does not implement it and has no
/// `dequeue`, so a balancing team cannot get one.
pub(crate) struct OwnQueue {
  shared: Arc<OwnShared>,
  /// Whether envelopes may go ahead of the others. Pekko's `NodeMessageQueue` is no
  /// deque (`Mailbox.scala:412`).
  takes_front: bool,
}

impl OwnQueue {
  pub(crate) fn new(takes_front: bool) -> Self {
    Self { shared: Arc::new(OwnShared::new()), takes_front }
  }

  /// Returns the one consumer of this queue to the first caller, and `None` to any
  /// other.
  pub(crate) fn take_consumer(&self) -> Option<OwnConsumer> {
    self.shared.claim_consumer().then(|| OwnConsumer::new(Arc::clone(&self.shared)))
  }

  /// Puts `envelope` behind the others.
  ///
  /// # Errors
  ///
  /// Hands the envelope back once the queue is closed.
  pub(crate) fn enqueue(&self, envelope: Envelope) -> Result<(), Envelope> {
    self.shared.push(envelope)
  }

  /// Puts `envelopes` ahead of every other one, in their order.
  ///
  /// # Errors
  ///
  /// Hands the envelopes back once the queue is closed, or when it is no deque.
  pub(crate) fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    if !self.takes_front || self.shared.is_closed() {
      return Err(envelopes);
    }
    if envelopes.is_empty() {
      return Ok(());
    }
    self.shared.push_first(envelopes)
  }

  /// Returns whether an envelope waits. A "no" says that each envelope pushed before
  /// this look has been handed out by its end, or that the queue is closed. It does not
  /// say that the queue was empty at one moment, and neither does Pekko's
  /// (`AbstractNodeQueue.java:108-117`).
  pub(crate) fn has_messages(&self) -> bool {
    self.shared.has_listed() || self.shared.has_buffered()
  }

  /// Returns how many envelopes wait: the exact number while nobody sends or takes, and
  /// an upper bound at some moment of the call otherwise, as Pekko's `count` does
  /// (`AbstractNodeQueue.java:120-136`). A closed queue counts none.
  pub(crate) fn number_of_messages(&self) -> usize {
    self.shared.count()
  }

  /// Closes the queue and returns what it held, in the order of a dequeue: what was put
  /// first, the buffer of `consumer`, and what senders have pushed.
  ///
  /// Without the consumer, somebody else has it, and takes the rest of its buffer to
  /// dead letters.
  pub(crate) fn close(&self, consumer: Option<Box<OwnConsumer>>) -> Vec<Envelope> {
    let (front, incoming) = self.shared.close();
    let mut held: Vec<Envelope> = front.flat_map(|node| node.value).collect();
    held.extend(consumer.into_iter().flat_map(|consumer| consumer.into_rest()));
    held.extend(incoming);
    held
  }
}
