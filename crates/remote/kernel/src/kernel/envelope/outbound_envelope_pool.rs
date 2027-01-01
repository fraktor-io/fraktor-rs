// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Cleared outbound slots (OutboundEnvelope.scala:49-55,95-99).

use super::{OutboundEnvelope, ReusableOutboundEnvelope};
use crate::kernel::sync::LockCell;
use alloc::{boxed::Box, collections::VecDeque};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

type Slot<M> = Box<Option<OutboundEnvelope<M>>>;

/// Bounded pool of reusable envelope slots shared by the send queue and encoder.
pub struct OutboundEnvelopePool<M> {
  capacity: usize,
  idle: LockCell<DropOneByOne<VecDeque<Slot<M>>>>,
}

impl<M> OutboundEnvelopePool<M> {
  /// Creates a pool retaining at most `capacity` idle slots.
  #[must_use]
  pub fn new(capacity: usize) -> Self {
    Self { capacity, idle: LockCell::new(SpinLockFactory.new_lock(), DropOneByOne::default()) }
  }

  /// Fills an idle slot or allocates a new one when the pool is empty.
  #[must_use]
  pub fn acquire(self: &Arc<Self>, envelope: OutboundEnvelope<M>) -> ReusableOutboundEnvelope<M> {
    let mut slot = self.idle.with(|idle| idle.pop_front()).unwrap_or_default();
    *slot = Some(envelope);
    ReusableOutboundEnvelope::new(Arc::clone(self), slot)
  }

  /// The number of slots available for reuse.
  #[must_use]
  pub fn available(&self) -> usize {
    self.idle.with(|idle| idle.len())
  }

  pub(super) fn release(&self, mut slot: Slot<M>) {
    let message = slot.take();
    let refused = self.idle.with(|idle| {
      if idle.len() < self.capacity {
        idle.push_back(slot);
        None
      } else {
        Some(slot)
      }
    });
    drop(refused);
    drop(message);
  }
}
