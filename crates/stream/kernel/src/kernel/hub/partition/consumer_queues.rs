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

//! What waits for each consumer (`PartitionQueueImpl`, `Hub.scala:1176-1268`).

use alloc::collections::BTreeMap;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::{consumer_event::ConsumerEvent, hub_event::HubEvent};
use crate::kernel::{
  buffer::{release, ElementBuffer},
  hub::hub_shared::HubShared,
  sync::LockCell,
};

/// What a hub shares with its sources.
pub(super) type SharedQueues<T> = HubShared<ConsumerQueues<T>, ConsumerEvent, HubEvent>;

pub(super) enum Queued<T> {
  Element(T),
  /// The producer has completed.
  Completed,
}

struct Queues<T> {
  by_id: DropOneByOne<BTreeMap<u64, ElementBuffer<Queued<T>>>>,
  total: usize,
}

/// The queues of the attached consumers. The hub fills them, and each consumer empties its own.
pub(super) struct ConsumerQueues<T>(LockCell<Queues<T>>);

/// What a consumer has found, and how much waited for all of them just before.
pub(super) struct Polled<T> {
  pub(super) item: Option<Queued<T>>,
  pub(super) buffered: usize,
}

impl<T> ConsumerQueues<T> {
  pub(super) fn new() -> Self {
    Self(LockCell::new(Queues { by_id: DropOneByOne(BTreeMap::new()), total: 0 }))
  }

  /// Gives the consumer `id` an empty queue.
  pub(super) fn open(&self, id: u64) {
    self.0.with(|queues| {
      queues.by_id.entry(id).or_default();
    });
  }

  /// How much waits for all consumers together.
  pub(super) fn total(&self) -> usize {
    self.0.with(|queues| queues.total)
  }

  /// How much waits for the consumer `id`, or `None` if it is not attached.
  pub(super) fn size(&self, id: u64) -> Option<usize> {
    self.0.with(|queues| queues.by_id.get(&id).map(ElementBuffer::len))
  }

  /// Puts `item` behind what waits for the consumer `id`. Returns false if it is not attached. The item
  /// is dropped then, outside the lock.
  pub(super) fn offer(&self, id: u64, item: Queued<T>) -> bool {
    let mut item = Some(item);
    self.0.with(|queues| {
      if let Some(queue) = queues.by_id.get_mut(&id) {
        if let Some(item) = item.take() {
          queue.push_back(item);
        }
        queues.total += 1;
      }
    });
    item.map(release).is_none()
  }

  /// Takes what has waited longest for the consumer `id`.
  pub(super) fn poll(&self, id: u64) -> Polled<T> {
    self.0.with(|queues| {
      let buffered = queues.total;
      let item = queues.by_id.get_mut(&id).and_then(ElementBuffer::pop_front);
      queues.total -= usize::from(item.is_some());
      Polled { item, buffered }
    })
  }

  /// Removes the queue of the consumer `id`, and drops what waited there outside the lock.
  pub(super) fn close(&self, id: u64) {
    let removed = self.0.with(|queues| {
      let removed = queues.by_id.remove(&id);
      queues.total -= removed.as_ref().map_or(0, ElementBuffer::len);
      removed
    });
    drop(removed);
  }
}
