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

//! The kernel's default queue: first in, first out, without a limit.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::mem;

use crate::kernel::dispatch::message_queue::ClassifiedEnvelope;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::message::Envelope;
use crate::kernel::sync::atomic_list::AtomicList;
use crate::kernel::sync::atomic_list::LatestFirst;
use crate::kernel::sync::atomic_list::ListNode;
use crate::kernel::sync::LockCell;
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "unbounded_queue_test.rs"]
mod tests;

type EnvelopeNode = ListNode<Envelope>;

/// A first-in, first-out queue without a limit, whose senders take no lock.
///
/// Mirrors `org.apache.pekko.dispatch.UnboundedMailbox`, whose senders take
/// no lock either.
///
/// Senders put envelopes on `incoming`. The consumer takes them from
/// `outgoing`, and only once `outgoing` is empty does it move everything
/// `incoming` holds there, so the consumer meets the senders once per batch,
/// not once per envelope (#2325). Every envelope in `outgoing` came before
/// every envelope in `incoming`, so the order is the order of arrival. The
/// members of a balancing team consume one queue together, so `outgoing` has
/// a lock, and whoever takes envelopes off `incoming` holds it.
///
/// Its [`drain`](MessageQueue::drain) closes the queue: an envelope that
/// comes later is handed back.
pub struct UnboundedQueue {
  incoming: AtomicList<Envelope>,
  outgoing: LockCell<DropOneByOne<VecDeque<Box<EnvelopeNode>>>>,
}

impl UnboundedQueue {
  /// Creates an empty queue whose consumers share a lock from `locks`.
  pub fn new(locks: &dyn LockFactory) -> Self {
    Self {
      incoming: AtomicList::new(),
      outgoing: LockCell::new(locks.new_lock(), "UnboundedQueue::outgoing", DropOneByOne::default()),
    }
  }

  /// Returns whether the queue has been drained and hands back what comes.
  pub(crate) fn is_closed(&self) -> bool {
    self.incoming.is_closed()
  }

  // The caller frees the node outside the lock.
  fn take_next(&self) -> Option<Box<EnvelopeNode>> {
    self.outgoing.with(|outgoing| {
      if outgoing.is_empty() {
        append(self.incoming.take(), outgoing);
      }
      outgoing.pop_front()
    })
  }

  // Closes the queue. The caller frees the nodes outside the lock.
  fn take_rest(&self) -> DropOneByOne<VecDeque<Box<EnvelopeNode>>> {
    self.outgoing.with(|outgoing| {
      append(self.incoming.close(), outgoing);
      mem::take(outgoing)
    })
  }

  // The second step of a look, for whoever found no envelope on `incoming`.
  // Both are read under `outgoing`'s lock, so a consumer cannot move the last
  // envelope between the two reads.
  fn holds_envelope(&self) -> bool {
    self.outgoing.with(|outgoing| !outgoing.is_empty() || self.incoming.holds_value())
  }
}

/// Drops the messages that no consumer has moved yet one at a time, as `outgoing` drops its own. By
/// itself, the list goes on after a panic of one drop, but not after a second one.
impl Drop for UnboundedQueue {
  fn drop(&mut self) {
    for node in self.incoming.close() {
      ignore_unwind(|| drop(node));
    }
  }
}

impl MessageQueue for UnboundedQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.incoming.push(envelope.into_envelope())
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.take_next().map(|node| node.value)
  }

  // A sender that has just put its envelope on `incoming` finds it there and
  // takes no lock.
  fn has_messages(&self) -> bool {
    self.incoming.holds_value() || self.holds_envelope()
  }

  // Counts by moving, so that a later count does not walk the same envelopes.
  fn number_of_messages(&self) -> usize {
    self.outgoing.with(|outgoing| {
      append(self.incoming.take(), outgoing);
      outgoing.len()
    })
  }

  fn drain(&self) -> Vec<Envelope> {
    self.take_rest().into_iter().map(|node| node.value).collect()
  }

  fn closes_on_drain(&self) -> bool {
    true
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.outgoing.with(|outgoing| {
      if self.is_closed() {
        return Err(envelopes);
      }
      for envelope in envelopes.into_iter().rev() {
        outgoing.push_front(EnvelopeNode::new(envelope));
      }
      Ok(())
    })
  }
}

/// Puts the envelopes that the consumer has just taken off a list behind those
/// in `outgoing`, the earliest first.
fn append(taken: LatestFirst<Envelope>, outgoing: &mut VecDeque<Box<EnvelopeNode>>) {
  let older = outgoing.len();
  for node in taken {
    outgoing.push_front(node);
  }
  outgoing.rotate_left(outgoing.len() - older);
}
