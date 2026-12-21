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

//! A bounded message queue that orders messages by priority and lets a
//! sender wait for room.

use alloc::{boxed::Box, vec::Vec};
use core::{cmp::Ordering, time::Duration};

use fraktor_actor_port::{sync::LockFactory, QueueConditionFactory};

use crate::kernel::{
  collections::bounded_blocking_queue::{BoundedBlockingQueue, PriorityBackingQueue, Tagged},
  dispatch::message_queue::{ClassifiedEnvelope, MessagePriority, MessageQueue},
  message::{Envelope, Message},
};

#[cfg(test)]
#[path = "bounded_priority_test.rs"]
mod tests;

/// The message queue of Pekko's `BoundedPriorityMailbox` and
/// `BoundedStablePriorityMailbox` (`Mailbox.scala:780-846`): a
/// `BoundedBlockingQueue` around a priority queue, holding at most
/// `capacity` envelopes, at which a sender waits for room for at most
/// `push_time_out`.
///
/// The priority function is the `PriorityGenerator` of the mailbox: the
/// lower its rank, the earlier the message leaves. It runs outside every
/// lock, in [`classify`](MessageQueue::classify), as for
/// [`PriorityQueue`](crate::kernel::dispatch::message_queue::PriorityQueue).
///
/// Pekko's `enqueue` waits inside `offer(handle, pushTimeOut)`; a fraktor
/// mailbox offers inside its gate and waits outside it, so the wait of that
/// `offer` runs in [`wait_for_room`](MessageQueue::wait_for_room). A push
/// time-out of zero never waits, as Pekko's `offer` with a zero time-out;
/// `Duration::MAX` waits as long as `put`.
pub struct BoundedPriorityQueue {
  priority: Box<dyn Fn(&Message) -> MessagePriority + Send + Sync>,
  push_time_out: Duration,
  queue: BoundedBlockingQueue<PrioritizedEnvelope, PriorityBackingQueue<Tagged<PrioritizedEnvelope>>>,
}

/// An envelope ordered by its priority alone, the element of the backing
/// queue (Pekko compares envelopes with the mailbox's comparator).
struct PrioritizedEnvelope {
  priority: MessagePriority,
  envelope: Envelope,
}

impl PartialEq for PrioritizedEnvelope {
  fn eq(&self, other: &Self) -> bool {
    self.priority == other.priority
  }
}

impl Eq for PrioritizedEnvelope {}

impl PartialOrd for PrioritizedEnvelope {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for PrioritizedEnvelope {
  // The least element leaves first, and the lowest rank goes first.
  fn cmp(&self, other: &Self) -> Ordering {
    self.priority.rank().cmp(&other.priority.rank())
  }
}

impl BoundedPriorityQueue {
  /// Creates the queue of a `BoundedPriorityMailbox`: messages of the same
  /// priority leave in no particular order.
  ///
  /// # Panics
  ///
  /// Panics when `capacity` is zero, as Pekko's `BoundedBlockingQueue`
  /// refuses a capacity of zero.
  pub fn new(
    priority: impl Fn(&Message) -> MessagePriority + Send + Sync + 'static,
    capacity: usize,
    push_time_out: Duration,
    locks: &dyn LockFactory,
    conditions: &dyn QueueConditionFactory,
  ) -> Self {
    let queue = BoundedBlockingQueue::new(capacity, Some(PriorityBackingQueue::new()), locks, conditions);
    Self { priority: Box::new(priority), push_time_out, queue }
  }

  /// Creates the queue of a `BoundedStablePriorityMailbox`: messages of the
  /// same priority leave in the order they came.
  ///
  /// # Panics
  ///
  /// Panics when `capacity` is zero.
  pub fn new_stable(
    priority: impl Fn(&Message) -> MessagePriority + Send + Sync + 'static,
    capacity: usize,
    push_time_out: Duration,
    locks: &dyn LockFactory,
    conditions: &dyn QueueConditionFactory,
  ) -> Self {
    let queue = BoundedBlockingQueue::new(capacity, Some(PriorityBackingQueue::stable()), locks, conditions);
    Self { priority: Box::new(priority), push_time_out, queue }
  }
}

impl MessageQueue for BoundedPriorityQueue {
  // The priority function is user code, so it runs here, outside every lock
  // (invariant I16).
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    let priority = (self.priority)(envelope.message());
    ClassifiedEnvelope::new(envelope, priority)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let priority = envelope.priority();
    let envelope = envelope.into_envelope();
    self.queue.offer(PrioritizedEnvelope { priority, envelope }).map_err(|refused| refused.envelope)
  }

  fn wait_for_room(&self, spent: &mut Duration) -> bool {
    // As `BoundedBlockingQueue.offer(e, timeout)` checks the size before the
    // time left, room comes before the time-out: a sender whose time is up
    // still takes room it finds.
    if self.queue.remaining_capacity() > 0 {
      return true;
    }
    let Some(left) = self.push_time_out.checked_sub(*spent).filter(|left| !left.is_zero()) else {
      return false;
    };
    let remaining = self.queue.wait_for_room(left);
    *spent = spent.saturating_add(left.saturating_sub(remaining));
    true
  }

  fn wake_waiting_senders(&self) {
    self.queue.wake_all_waiting_for_room();
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.queue.poll().map(|prioritized| prioritized.envelope)
  }

  fn has_messages(&self) -> bool {
    !self.queue.is_empty()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.len()
  }

  fn drain(&self) -> Vec<Envelope> {
    // The mailbox drains inside its gate, so the waiting senders are woken
    // later, by `wake_waiting_senders`.
    self.queue.take_all().into_iter().map(|prioritized| prioritized.envelope).collect()
  }
}
