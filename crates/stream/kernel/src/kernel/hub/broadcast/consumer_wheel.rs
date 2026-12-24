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

//! The consumers of a hub by the offset that each of them reported last (`Hub.scala:599-615`).

use alloc::{collections::BTreeMap, vec::Vec};
use core::mem;

use super::consumer_event::ConsumerEvent;
use crate::kernel::{error::StreamError, hub::hub_consumer::HubConsumer};

/// A bucket queue: twice as many slots as the buffer has, each with the consumers at its offset.
pub(super) struct ConsumerWheel {
  slots: Vec<BTreeMap<u64, HubConsumer<ConsumerEvent>>>,
  mask: u32,
}

impl ConsumerWheel {
  pub(super) fn new(buffer_size: u32) -> Self {
    let size = buffer_size * 2;
    Self { slots: (0..size).map(|_| BTreeMap::new()).collect(), mask: size - 1 }
  }

  pub(super) fn add(&mut self, consumer: HubConsumer<ConsumerEvent>, offset: u32) {
    let index = self.index(offset);
    self.slots[index].insert(consumer.id, consumer);
  }

  /// Takes the consumer `id` out of the slot of `offset`, if it is there.
  pub(super) fn remove(&mut self, id: u64, offset: u32) -> Option<HubConsumer<ConsumerEvent>> {
    let index = self.index(offset);
    let slot = &mut self.slots[index];
    let consumer = slot.remove(&id);
    if slot.is_empty() {
      drop(mem::take(slot));
    }
    consumer
  }

  pub(super) fn is_empty_at(&self, offset: u32) -> bool {
    self.slots[self.index(offset)].is_empty()
  }

  pub(super) fn wake(&self, offset: u32) {
    for consumer in self.slots[self.index(offset)].values() {
      consumer.callback.invoke(ConsumerEvent::Wakeup);
    }
  }

  pub(super) fn tell_all_completed(&self, failure: Option<&StreamError>) {
    for consumer in self.slots.iter().flat_map(BTreeMap::values) {
      consumer.callback.invoke(ConsumerEvent::HubCompleted(failure.cloned()));
    }
  }

  const fn index(&self, offset: u32) -> usize {
    (offset & self.mask) as usize
  }
}
