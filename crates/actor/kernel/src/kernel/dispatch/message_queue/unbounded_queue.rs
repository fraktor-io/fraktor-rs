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

use alloc::collections::VecDeque;
use alloc::vec::Vec;

use crate::kernel::dispatch::message_queue::ClassifiedEnvelope;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::message::Envelope;
use crate::kernel::sync::LockCell;
use fraktor_actor_port::sync::LockFactory;

/// A first-in, first-out queue without a limit, guarded by locks.
///
/// Mirrors `org.apache.pekko.dispatch.UnboundedMailbox`.
///
/// Senders put envelopes on `incoming`. The consumer takes them from
/// `outgoing`, and only once `outgoing` is empty does it take everything
/// `incoming` holds in one swap, so the consumer meets the senders' lock once
/// per batch, not once per envelope (#2325). Every envelope in `outgoing` came
/// before every envelope in `incoming`, so the order is the order of arrival.
/// A lock taken on both takes `outgoing` first.
use core::mem;
pub struct UnboundedQueue {
  incoming: LockCell<VecDeque<Envelope>>,
  outgoing: LockCell<VecDeque<Envelope>>,
}

impl UnboundedQueue {
  /// Creates an empty queue guarded by locks from `locks`.
  pub fn new(locks: &dyn LockFactory) -> Self {
    Self {
      incoming: LockCell::new(locks.new_lock(), "UnboundedQueue::incoming", VecDeque::new()),
      outgoing: LockCell::new(locks.new_lock(), "UnboundedQueue::outgoing", VecDeque::new()),
    }
  }
}

impl MessageQueue for UnboundedQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let envelope = envelope.into_envelope();
    self.incoming.with(|queue| queue.push_back(envelope));
    Ok(())
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.outgoing.with(|outgoing| {
      if outgoing.is_empty() {
        // `outgoing` is empty, so the swap hands its spare capacity to the
        // senders and drops nothing inside the locks.
        self.incoming.with(|incoming| mem::swap(outgoing, incoming));
      }
      outgoing.pop_front()
    })
  }

  // Both buffers are read under `outgoing`'s lock, so a consumer cannot take
  // from `outgoing` between the two reads.
  fn has_messages(&self) -> bool {
    self.outgoing.with(|outgoing| !outgoing.is_empty() || self.incoming.with(|incoming| !incoming.is_empty()))
  }

  fn number_of_messages(&self) -> usize {
    self.outgoing.with(|outgoing| outgoing.len() + self.incoming.with(|incoming| incoming.len()))
  }

  fn drain(&self) -> Vec<Envelope> {
    // Both buffers are swapped out whole, so a closed mailbox keeps no buffer
    // and no envelope is dropped inside the locks.
    let (older, newer) = self.outgoing.with(|outgoing| (mem::take(outgoing), self.incoming.with(mem::take)));
    let mut drained = Vec::from(older);
    drained.extend(newer);
    drained
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.outgoing.with(|queue| {
      for envelope in envelopes.into_iter().rev() {
        queue.push_front(envelope);
      }
    });
    Ok(())
  }
}
