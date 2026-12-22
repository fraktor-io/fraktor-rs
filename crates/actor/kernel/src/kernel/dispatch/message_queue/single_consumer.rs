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

use super::MessageQueue;
use crate::kernel::{
  actor::dispatch_settings::CapacityLimit, dispatch::message_queue::ClassifiedEnvelope, message::Envelope,
  sync::LockCell,
};
use alloc::{collections::VecDeque, vec::Vec};
use core::mem;
use fraktor_actor_port::sync::LockFactory;

/// FIFO without deque insertion or waits for room.
pub(crate) struct SingleConsumerQueue {
  capacity: CapacityLimit,
  messages: LockCell<VecDeque<Envelope>>,
}

impl SingleConsumerQueue {
  pub(crate) fn new(capacity: CapacityLimit, locks: &dyn LockFactory) -> Self {
    Self { capacity, messages: LockCell::new(locks.new_lock(), "SingleConsumerQueue", VecDeque::new()) }
  }
}

impl MessageQueue for SingleConsumerQueue {
  fn enqueue_classified(&self, message: ClassifiedEnvelope) -> Result<(), Envelope> {
    let envelope = message.into_envelope();
    self.messages.with(|messages| {
      if !self.capacity.allows(messages.len()) {
        return Err(envelope);
      }
      messages.push_back(envelope);
      Ok(())
    })
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.messages.with(VecDeque::pop_front)
  }

  fn has_messages(&self) -> bool {
    self.messages.with(|messages| !messages.is_empty())
  }

  fn number_of_messages(&self) -> usize {
    self.messages.with(|messages| messages.len())
  }

  fn drain(&self) -> Vec<Envelope> {
    Vec::from(self.messages.with(mem::take))
  }
}
