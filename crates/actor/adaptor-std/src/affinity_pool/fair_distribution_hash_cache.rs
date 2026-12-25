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

//! Default affinity queue selector with map-based round-robin up to a
//! configurable threshold, falling back to Phil Bagwell's `sbhash`.

use std::{
  collections::HashMap,
  ptr,
  sync::{Mutex, PoisonError},
};

use fraktor_actor_port::Runnable;

use super::queue_selector::QueueSelector;

/// Maximum valid `fair-work-distribution.threshold` (`AffinityPool.scala:425`).
const MAX_FAIR_DISTRIBUTION_THRESHOLD: usize = 2048;

/// Full `(data, vtable)` key for a [`Runnable`], avoiding 32-bit fold
/// collisions in the fair-distribution cache while keeping repeated runs of
/// the same mailbox pinned to the same worker queue (`Runnable::data` +
/// `Runnable::vtable`).
type RunnableKey = (usize, usize);

/// Maps each distinct [`Runnable`] `(data, vtable)` pair to a worker queue,
/// using round-robin assignment cached in a bounded map up to `threshold`
/// distinct entries and falling back to `sbhash` beyond the threshold.
///
/// Mirrors Pekko v2.0.0's `FairDistributionHashCache`
/// (`AffinityPool.scala:423-462`, `reference.conf:445-472`).
pub struct FairDistributionHashCache {
  threshold: usize,
  cache: Mutex<HashMap<RunnableKey, usize>>,
}

impl FairDistributionHashCache {
  /// Creates a selector with the given `threshold` (`0..=2048`).
  ///
  /// When `threshold == 0`, map-based caching is disabled and only the hash
  /// function is used (`AffinityPool.scala:443-444`).
  ///
  /// # Panics
  ///
  /// Panics if `threshold` exceeds `2048`.
  #[must_use]
  pub fn new(threshold: usize) -> Self {
    assert!(
      threshold <= MAX_FAIR_DISTRIBUTION_THRESHOLD,
      "fair-work-distribution.threshold must be between 0 and {MAX_FAIR_DISTRIBUTION_THRESHOLD}"
    );
    Self { threshold, cache: Mutex::new(HashMap::new()) }
  }

  /// Returns the configured fair-distribution threshold.
  #[must_use]
  pub const fn threshold(&self) -> usize {
    self.threshold
  }

  /// Phil Bagwell's `sbhash` bit-mixer (`AffinityPool.scala:439-440`).
  const fn improve(h: u32) -> u32 {
    0x7FFF_FFFF & (h.wrapping_mul(0x9E37_75CD).swap_bytes().wrapping_mul(0x9E37_75CD))
  }

  const fn fold_usize(value: usize) -> u32 {
    let hi = match value.checked_shr(32) {
      | Some(v) => v as u32,
      | None => 0,
    };
    hi ^ (value as u32)
  }

  fn runnable_key(task: &Runnable) -> RunnableKey {
    match task.affinity_key() {
      | Some(key) => (key, 0),
      | None => (task.data() as usize, ptr::from_ref(task.vtable()) as usize),
    }
  }

  const fn hash_key(key: RunnableKey) -> u32 {
    Self::fold_usize(key.0) ^ Self::fold_usize(key.1).rotate_left(13)
  }
}

impl QueueSelector for FairDistributionHashCache {
  fn select_queue(&self, task: &Runnable, queues: usize) -> usize {
    let key = Self::runnable_key(task);
    let hash = Self::hash_key(key);
    if self.threshold == 0 {
      return (Self::improve(hash) as usize) % queues;
    }
    let mut cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(&existing) = cache.get(&key) {
      return existing % queues;
    }
    if cache.len() >= self.threshold {
      return (Self::improve(hash) as usize) % queues;
    }
    let index = cache.len() % queues;
    cache.insert(key, index);
    index
  }
}
