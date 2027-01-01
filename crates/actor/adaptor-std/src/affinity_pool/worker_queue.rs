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

//! Per-worker bounded MPSC task queue for [`AffinityPoolExecutor`](super::AffinityPoolExecutor).

use std::{
  collections::VecDeque,
  mem,
  sync::{
    atomic::{AtomicU8, Ordering},
    Mutex, PoisonError,
  },
};

use fraktor_actor_port::Runnable;

use super::pool_state::PoolState;
use crate::drop_one_by_one::DropOneByOne;

#[cfg(test)]
#[path = "worker_queue_test.rs"]
mod tests;

/// Bounded per-worker queue (`BoundedAffinityTaskQueue`,
/// `AffinityPool.scala:102`).
pub(super) struct WorkerQueue {
  capacity: usize,
  tasks: Mutex<DropOneByOne<VecDeque<Runnable>>>,
}

impl WorkerQueue {
  /// Creates an empty bounded queue with capacity `capacity`.
  pub(super) fn new(capacity: usize) -> Self {
    Self { capacity, tasks: Mutex::new(DropOneByOne(VecDeque::with_capacity(capacity.min(512)))) }
  }

  /// Attempts to enqueue `task` while `pool_state` still accepts tasks and the
  /// queue is below capacity. Returns `Err(task)` on rejection.
  pub(super) fn try_push_while_accepting(&self, task: Runnable, pool_state: &AtomicU8) -> Result<(), Runnable> {
    let mut guard = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
    if !PoolState::from_u8(pool_state.load(Ordering::Acquire)).accepts_tasks() || guard.len() >= self.capacity {
      return Err(task);
    }
    guard.push_back(task);
    Ok(())
  }

  /// Removes and returns the oldest queued task, or `None` if empty.
  pub(super) fn poll(&self) -> Option<Runnable> {
    self.tasks.lock().unwrap_or_else(PoisonError::into_inner).pop_front()
  }

  /// Detaches and returns all queued tasks so the caller can drop them outside
  /// the queue lock.
  pub(super) fn drain_all(&self) -> DropOneByOne<VecDeque<Runnable>> {
    let mut guard = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
    mem::take(&mut *guard)
  }
}
