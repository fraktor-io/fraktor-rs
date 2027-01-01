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

//! FIFO for the two single-consumer mailbox types.

use super::{MessageQueue, UnboundedQueue};
use crate::kernel::{
  actor::dispatch_settings::CapacityLimit, dispatch::message_queue::ClassifiedEnvelope, drop_one_by_one::DropOneByOne,
  message::Envelope, sync::LockCell,
};
use alloc::{collections::VecDeque, vec::Vec};
use core::{mem, num::NonZeroUsize};
use fraktor_actor_port::sync::LockFactory;

/// FIFO without deque insertion or waits for room.
pub(crate) enum SingleConsumerQueue {
  /// The default queue without its deque insertion.
  Unlimited(UnboundedQueue),
  /// A sender compares the length with the bound and adds its envelope in one
  /// step, inside the lock.
  Limited { bound: NonZeroUsize, messages: LockCell<DropOneByOne<VecDeque<Envelope>>> },
}

impl SingleConsumerQueue {
  pub(crate) fn new(capacity: CapacityLimit, locks: &dyn LockFactory) -> Self {
    match capacity {
      | CapacityLimit::Unlimited => Self::Unlimited(UnboundedQueue::new(locks)),
      | CapacityLimit::Limited(bound) => Self::Limited {
        bound,
        messages: LockCell::new(locks.new_lock(), "SingleConsumerQueue", DropOneByOne::default()),
      },
    }
  }
}

impl MessageQueue for SingleConsumerQueue {
  fn enqueue_classified(&self, message: ClassifiedEnvelope) -> Result<(), Envelope> {
    match self {
      | Self::Unlimited(queue) => queue.enqueue_classified(message),
      | Self::Limited { bound, messages } => {
        let envelope = message.into_envelope();
        messages.with(|messages| {
          if messages.len() >= bound.get() {
            return Err(envelope);
          }
          messages.push_back(envelope);
          Ok(())
        })
      },
    }
  }

  fn dequeue(&self) -> Option<Envelope> {
    match self {
      | Self::Unlimited(queue) => queue.dequeue(),
      | Self::Limited { messages, .. } => messages.with(|messages| messages.pop_front()),
    }
  }

  fn has_messages(&self) -> bool {
    match self {
      | Self::Unlimited(queue) => queue.has_messages(),
      | Self::Limited { messages, .. } => messages.with(|messages| !messages.is_empty()),
    }
  }

  fn number_of_messages(&self) -> usize {
    match self {
      | Self::Unlimited(queue) => queue.number_of_messages(),
      | Self::Limited { messages, .. } => messages.with(|messages| messages.len()),
    }
  }

  fn drain(&self) -> Vec<Envelope> {
    match self {
      | Self::Unlimited(queue) => queue.drain(),
      | Self::Limited { messages, .. } => Vec::from(messages.with(mem::take).into_inner()),
    }
  }

  fn closes_on_drain(&self) -> bool {
    match self {
      | Self::Unlimited(queue) => queue.closes_on_drain(),
      | Self::Limited { .. } => false,
    }
  }
}
