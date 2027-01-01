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

//! Fixed-capacity LRU cache, its policy hooks, statistics, and construction errors (`LruBoundedCache.scala`).
//!
//! Fixed-capacity Robin-Hood hash cache with backward-shift deletion and age-based eviction
//! (`LruBoundedCache.scala`).

mod cache_statistics;
mod lru_bounded_cache_error;
mod lru_cache_policy;

pub use cache_statistics::CacheStatistics;
pub use lru_bounded_cache_error::LruBoundedCacheError;
pub use lru_cache_policy::LruCachePolicy;

use alloc::{vec, vec::Vec};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// Bounded Robin-Hood hash cache that evicts stale entries instead of resizing.
#[derive(Debug)]
pub struct LruBoundedCache<K, V, P> {
  capacity: usize,
  mask: usize,
  evict_age_threshold: i32,
  epoch: i32,
  keys: DropOneByOne<Vec<Option<K>>>,
  values: DropOneByOne<Vec<Option<V>>>,
  hashes: Vec<i32>,
  epochs: Vec<i32>,
  policy: P,
}

impl<K, V, P> LruBoundedCache<K, V, P>
where
  K: Eq,
  V: Clone,
  P: LruCachePolicy<K, V>,
{
  /// Creates a new cache with power-of-two `capacity` and `evict_age_threshold <= capacity`.
  ///
  /// # Errors
  ///
  /// Returns [`LruBoundedCacheError`] on zero, non-power-of-two capacity, or invalid threshold.
  pub fn new(capacity: usize, evict_age_threshold: usize, policy: P) -> Result<Self, LruBoundedCacheError> {
    if capacity == 0 {
      return Err(LruBoundedCacheError::ZeroCapacity);
    }
    if !capacity.is_power_of_two() {
      return Err(LruBoundedCacheError::NonPowerOfTwoCapacity);
    }
    if evict_age_threshold > capacity || evict_age_threshold > i32::MAX as usize {
      return Err(LruBoundedCacheError::InvalidAgeThreshold);
    }
    let (threshold, epoch) = (evict_age_threshold as i32, i32::MAX - 1);
    Ok(Self {
      capacity,
      mask: capacity - 1,
      evict_age_threshold: threshold,
      epoch,
      keys: empty_slots(capacity),
      values: empty_slots(capacity),
      hashes: vec![0; capacity],
      epochs: vec![epoch.wrapping_sub(threshold); capacity],
      policy,
    })
  }

  /// Looks up `key` without computing or updating usage epoch.
  #[must_use]
  pub fn get(&self, key: &K) -> Option<&V> {
    let hash = self.policy.hash(key);
    let (mut pos, mut dist) = ((hash as usize) & self.mask, 0_usize);
    loop {
      self.values[pos].as_ref()?;
      if dist > self.slot_probe_distance(pos) {
        return None;
      }
      if self.hashes[pos] == hash && self.keys[pos].as_ref() == Some(key) {
        return self.values[pos].as_ref();
      }
      (pos, dist) = ((pos + 1) & self.mask, dist + 1);
    }
  }

  /// Returns a cached value for `key` or computes and caches it according to the policy.
  ///
  /// # Panics
  ///
  /// Panics if an occupied slot holds no value, which the lookup rules out before it reads the slot.
  pub fn get_or_compute(&mut self, key: K) -> V {
    if !self.policy.is_key_cacheable(&key) {
      return self.policy.compute(&key);
    }
    let hash = self.policy.hash(&key);
    self.epoch = self.epoch.wrapping_add(1);
    let (mut pos, mut dist) = ((hash as usize) & self.mask, 0_usize);
    loop {
      if self.values[pos].is_none() || dist > self.slot_probe_distance(pos) {
        let value = self.policy.compute(&key);
        if self.policy.is_value_cacheable(&value) {
          if self.values[pos].is_none() {
            self.store_at(pos, key, hash, value.clone(), self.epoch);
          } else {
            self.move_entry(pos, key, hash, value.clone(), dist);
          }
        }
        return value;
      }
      if self.hashes[pos] == hash && self.keys[pos].as_ref() == Some(&key) {
        self.epochs[pos] = self.epoch;
        return self.values[pos].clone().expect("occupied slot has value");
      }
      (pos, dist) = ((pos + 1) & self.mask, dist + 1);
    }
  }

  /// Returns occupancy and probe-distance statistics for the current table state.
  #[must_use]
  pub fn stats(&self) -> CacheStatistics {
    let (sum, count, max) = (0..self.capacity).filter(|&slot| self.values[slot].is_some()).fold(
      (0_usize, 0_usize, 0_usize),
      |(sum, count, max), slot| {
        let dist = self.slot_probe_distance(slot);
        (sum + dist, count + 1, max.max(dist))
      },
    );
    CacheStatistics::new(count, max, sum as f64 / count as f64)
  }

  /// Computes the circular probe distance from `ideal_slot` to `actual_slot`.
  #[must_use]
  pub const fn probe_distance_of(&self, ideal_slot: usize, actual_slot: usize) -> usize {
    ((actual_slot & self.mask) + self.capacity - (ideal_slot & self.mask)) & self.mask
  }

  fn store_at(&mut self, pos: usize, key: K, hash: i32, value: V, epoch: i32) {
    (self.keys[pos], self.values[pos], self.hashes[pos], self.epochs[pos]) = (Some(key), Some(value), hash, epoch);
  }

  fn slot_probe_distance(&self, slot: usize) -> usize {
    self.probe_distance_of((self.hashes[slot] as usize) & self.mask, slot)
  }

  fn remove_at(&mut self, mut position: usize) {
    loop {
      let next = (position + 1) & self.mask;
      if self.values[next].is_none() || self.slot_probe_distance(next) == 0 {
        self.keys[position] = None;
        self.values[position] = None;
        return;
      }
      self.keys[position] = self.keys[next].take();
      self.values[position] = self.values[next].take();
      self.hashes[position] = self.hashes[next];
      self.epochs[position] = self.epochs[next];
      position = next;
    }
  }

  fn move_entry(&mut self, mut pos: usize, mut k: K, mut h: i32, mut v: V, mut dist: usize) {
    let mut ep = self.epoch;
    loop {
      if self.values[pos].is_none() {
        self.store_at(pos, k, h, v, ep);
        return;
      }
      let other_ep = self.epochs[pos];
      if self.epoch.wrapping_sub(other_ep) >= self.evict_age_threshold {
        self.remove_at(pos);
        pos = (h as usize) & self.mask;
        dist = 0;
        continue;
      }
      let other_dist = self.slot_probe_distance(pos);
      if dist > other_dist {
        k = self.keys[pos].replace(k).expect("occupied slot has key");
        v = self.values[pos].replace(v).expect("occupied slot has value");
        let other_h = self.hashes[pos];
        self.hashes[pos] = h;
        self.epochs[pos] = ep;
        (h, ep, dist) = (other_h, other_ep, other_dist + 1);
      } else {
        dist += 1;
      }
      pos = (pos + 1) & self.mask;
    }
  }
}

fn empty_slots<T>(capacity: usize) -> DropOneByOne<Vec<Option<T>>> {
  let mut slots = DropOneByOne(Vec::with_capacity(capacity));
  slots.resize_with(capacity, || None);
  slots
}
