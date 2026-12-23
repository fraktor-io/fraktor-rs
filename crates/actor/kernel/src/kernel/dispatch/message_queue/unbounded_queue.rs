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
use core::marker::PhantomData;
use core::mem;
use core::ops::ControlFlow;
use core::ptr;

use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::dispatch::message_queue::ClassifiedEnvelope;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::message::Envelope;
use crate::kernel::sync::LockCell;
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "unbounded_queue_test.rs"]
mod tests;

/// The front of a list that holds no envelope.
const NONE: usize = 0;
/// The front of a list that is closed. No node has this address.
const CLOSED: usize = 1;

const _: () = assert!(mem::align_of::<EnvelopeNode>() > CLOSED, "a node could have the address that says closed");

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
  incoming: LatestFirstEnvelopes,
  outgoing: LockCell<VecDeque<Box<EnvelopeNode>>>,
}

impl UnboundedQueue {
  /// Creates an empty queue whose consumers share a lock from `locks`.
  pub fn new(locks: &dyn LockFactory) -> Self {
    Self {
      incoming: LatestFirstEnvelopes::new(),
      outgoing: LockCell::new(locks.new_lock(), "UnboundedQueue::outgoing", VecDeque::new()),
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
        self.incoming.move_to(outgoing);
      }
      outgoing.pop_front()
    })
  }

  // Closes the queue. The caller frees the nodes outside the lock.
  fn take_rest(&self) -> VecDeque<Box<EnvelopeNode>> {
    self.outgoing.with(|outgoing| {
      self.incoming.close(outgoing);
      mem::take(outgoing)
    })
  }

  // The second step of a look, for whoever found no envelope on `incoming`.
  // Both are read under `outgoing`'s lock, so a consumer cannot move the last
  // envelope between the two reads.
  fn holds_envelope(&self) -> bool {
    self.outgoing.with(|outgoing| !outgoing.is_empty() || self.incoming.holds_envelope())
  }
}

impl MessageQueue for UnboundedQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.incoming.push(envelope.into_envelope())
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.take_next().map(|node| node.envelope)
  }

  // A sender that has just put its envelope on `incoming` finds it there and
  // takes no lock.
  fn has_messages(&self) -> bool {
    self.incoming.holds_envelope() || self.holds_envelope()
  }

  // Counts by moving, so that a later count does not walk the same envelopes.
  fn number_of_messages(&self) -> usize {
    self.outgoing.with(|outgoing| {
      self.incoming.move_to(outgoing);
      outgoing.len()
    })
  }

  fn drain(&self) -> Vec<Envelope> {
    self.take_rest().into_iter().map(|node| node.envelope).collect()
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

/// An envelope on its way through the queue, in an allocation that the
/// sender makes and the consumer frees.
struct EnvelopeNode {
  /// The front of the list when the sender last saw it. It means nothing
  /// once the node is off the list.
  earlier: usize,
  envelope: Envelope,
}

impl EnvelopeNode {
  fn new(envelope: Envelope) -> Box<Self> {
    Box::new(Self { earlier: NONE, envelope })
  }
}

/// The envelopes that senders have put on a queue and its consumer has not
/// taken, linked from the latest to the earliest.
///
/// Pekko keeps a mailbox's system messages this way
/// (`DefaultSystemMessageQueue`, `Mailbox.scala:487-527`): a sender puts its
/// message in front with a compare-and-set, the consumer takes the whole list
/// and reverses it, and a mark in place of the front turns senders away once
/// the mailbox is closed.
///
/// **A sender on its way.** A sender links its node to the front it sees and
/// makes it the front with one compare-and-set. Until then nobody else knows
/// the node, so a sender that stops on its way holds up no other sender, no
/// consumer, and no close. After a close it gets its envelope back.
///
/// **Links are addresses.** The consumer may free a node that a sender has
/// seen, and a new node may get its address before that sender's
/// compare-and-set. The compare-and-set succeeds then, as it should: the node
/// at that address is the front. A pointer to the freed node must not be used
/// to reach the new one, so a link is an address with exposed provenance.
struct LatestFirstEnvelopes {
  latest: AtomicUsize,
  /// The list owns its envelopes and crosses threads only if they may.
  envelopes: PhantomData<Envelope>,
}

impl LatestFirstEnvelopes {
  const fn new() -> Self {
    Self { latest: AtomicUsize::new(NONE), envelopes: PhantomData }
  }

  /// Puts `envelope` in front of the list.
  ///
  /// # Errors
  ///
  /// Hands the envelope back once the list is closed.
  fn push(&self, envelope: Envelope) -> Result<(), Envelope> {
    let mut node = self.link(EnvelopeNode::new(envelope));
    loop {
      match self.publish(node) {
        | ControlFlow::Break(outcome) => return outcome,
        | ControlFlow::Continue(relinked) => node = relinked,
      }
    }
  }

  /// The first step of a push: links `node` to the front it sees.
  fn link(&self, mut node: Box<EnvelopeNode>) -> Box<EnvelopeNode> {
    node.earlier = self.latest.load(Ordering::Acquire);
    node
  }

  /// The second step of a push: makes `node` the front if the front is still
  /// what the node is linked to, and otherwise continues with the node linked
  /// to the front there is now. Breaks with what the push comes to.
  fn publish(&self, node: Box<EnvelopeNode>) -> ControlFlow<Result<(), Envelope>, Box<EnvelopeNode>> {
    let earlier = node.earlier;
    if earlier == CLOSED {
      return ControlFlow::Break(Err(node.envelope));
    }
    let node = Box::into_raw(node);
    // Release: whoever takes the list sees what this sender wrote into the
    // node. Acquire: a sender that meets the mark sees what came before it.
    match self.latest.compare_exchange(earlier, node.expose_provenance(), Ordering::Release, Ordering::Acquire) {
      | Ok(_) => ControlFlow::Break(Ok(())),
      | Err(latest) => {
        // SAFETY: `into_raw` gave the node up just above, and the
        // compare-and-set that failed told nobody its address.
        let mut node = unsafe { Box::from_raw(node) };
        node.earlier = latest;
        ControlFlow::Continue(node)
      },
    }
  }

  fn holds_envelope(&self) -> bool {
    is_node(self.latest.load(Ordering::Acquire))
  }

  fn is_closed(&self) -> bool {
    self.latest.load(Ordering::Acquire) == CLOSED
  }

  /// Moves every envelope behind those in `taken`, in the order they came. A
  /// closed list stays closed.
  fn move_to(&self, taken: &mut VecDeque<Box<EnvelopeNode>>) {
    let list = self.latest.fetch_update(Ordering::Acquire, Ordering::Acquire, |latest| is_node(latest).then_some(NONE));
    if let Ok(latest) = list {
      append(latest, taken);
    }
  }

  /// Closes the list for good and moves what it held as
  /// [`move_to`](Self::move_to) does.
  fn close(&self, taken: &mut VecDeque<Box<EnvelopeNode>>) {
    append(self.latest.swap(CLOSED, Ordering::AcqRel), taken);
  }
}

impl Drop for LatestFirstEnvelopes {
  fn drop(&mut self) {
    // The nodes leave the list before the first envelope is dropped.
    self.close(&mut VecDeque::new());
  }
}

fn is_node(front: usize) -> bool {
  front != NONE && front != CLOSED
}

/// Puts the nodes of a list, whose front the caller has just taken off it,
/// behind those in `taken`, the earliest first.
fn append(mut latest: usize, taken: &mut VecDeque<Box<EnvelopeNode>>) {
  let older = taken.len();
  while is_node(latest) {
    // SAFETY: The caller replaced the front, so no other consumer reaches
    // these nodes, and a sender never follows a link. Each address was
    // exposed when `into_raw` gave its node up, the acquiring take sees what
    // the sender wrote there, and the walk meets each node once.
    let node = unsafe { Box::from_raw(ptr::with_exposed_provenance_mut::<EnvelopeNode>(latest)) };
    latest = node.earlier;
    taken.push_front(node);
  }
  taken.rotate_left(taken.len() - older);
}
