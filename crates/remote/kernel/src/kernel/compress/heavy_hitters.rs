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

//! Top-N heavy-hitter tracker (`TopHeavyHitters.scala`).

use alloc::borrow::ToOwned;
use alloc::vec;
use alloc::vec::Vec;
use core::borrow::Borrow;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_remote_domain::compression_table::HeavyHitterCapacity;

use super::heavy_hitters_error::HeavyHittersError;
use super::sketch_hashable::SketchHashable;

/// Open-addressing hash table paired with a min-heap tracking the top `max` heavy hitters.
///
/// Port of Apache Pekko's `TopHeavyHitters[T]`. Supports both weight increases and weight
/// decreases (for frequency-sketch aging/reset).
#[derive(Debug, Clone)]
pub(crate) struct HeavyHitters<T> {
  capacity: HeavyHitterCapacity,
  hashes: Vec<i32>,
  items: DropOneByOne<Vec<Option<T>>>,
  heap_index: Vec<Option<usize>>,
  weights: Vec<i64>,
  heap: Vec<Option<usize>>,
}

impl<T: Eq + SketchHashable> HeavyHitters<T> {
  /// A tracker of a checked size.
  pub(crate) fn with_capacity(capacity: HeavyHitterCapacity) -> Self {
    let table_cap = capacity.table_capacity() as usize;
    let heap_cap = capacity.adjusted_max() as usize;
    let mut items = DropOneByOne(Vec::with_capacity(table_cap));
    items.resize_with(table_cap, || None);
    Self {
      capacity,
      hashes: vec![0; table_cap],
      items,
      heap_index: vec![None; table_cap],
      weights: vec![0; table_cap],
      heap: vec![None; heap_cap],
    }
  }

  /// Returns the weight of the lowest tracked heavy hitter, or `0` when the table is not full.
  #[must_use]
  pub(crate) fn lowest_hitter_weight(&self) -> i64 {
    self.heap[0].map_or(0, |slot| self.weights[slot])
  }

  /// Iterates over the currently tracked heavy hitters in arbitrary order.
  ///
  /// Yields nothing when `max == 0`.
  pub(crate) fn iter(&self) -> impl Iterator<Item = &T> {
    let limit = self.capacity.max() as usize;
    self.heap[..limit].iter().filter_map(|slot| slot.and_then(|idx| self.items[idx].as_ref()))
  }

  /// [`Self::update`] for a borrowed item, which is copied only when it is newly admitted.
  pub(super) fn update_borrowed<Q>(&mut self, item: &Q, count: i64)
  where
    T: Borrow<Q>,
    Q: Eq + SketchHashable + ToOwned<Owned = T> + ?Sized,
  {
    if let Some(hash_code) = self.reweigh(item, count) {
      self.insert_known_new_heavy(hash_code, item.to_owned(), count);
    }
  }

  /// Updates the weight of a tracked `item`; returns the hash of an untracked one that qualifies.
  fn reweigh<Q>(&mut self, item: &Q, count: i64) -> Option<i32>
  where
    T: Borrow<Q>,
    Q: Eq + SketchHashable + ?Sized,
  {
    let count = count.max(0);
    let hash_code = item.sketch_hash();
    let start_index = self.capacity.hash_slot(hash_code) as usize;
    if let Some(slot) = self.find_item_idx(start_index, hash_code, item) {
      let old_count = self.weights[slot];
      self.weights[slot] = count;
      if let Some(pos) = self.heap_index[slot] {
        if count > old_count {
          self.fix_heap_down(pos);
        } else if count < old_count {
          self.fix_heap_up(pos);
        }
      }
      None
    } else {
      HeavyHitterCapacity::qualifies_new(count, self.lowest_hitter_weight()).then_some(hash_code)
    }
  }

  fn find_item_idx<Q>(&self, start_index: usize, hash_code: i32, target: &Q) -> Option<usize>
  where
    T: Borrow<Q>,
    Q: Eq + ?Sized,
  {
    let mut index = start_index;
    for _ in 0..self.capacity.table_capacity() {
      if self.hashes[index] == hash_code && self.items[index].as_ref().is_some_and(|item| item.borrow() == target) {
        return Some(index);
      }
      index = self.capacity.next_slot(index as u32) as usize;
    }
    None
  }

  fn insert_known_new_heavy(&mut self, hash_code: i32, item: T, count: i64) {
    let count = count.max(0);
    if let Some(slot) = self.heap[0] {
      (self.items[slot], self.heap_index[slot], self.hashes[slot], self.weights[slot]) = (None, None, 0, 0);
    }
    let mut index = self.capacity.hash_slot(hash_code) as usize;
    while self.items[index].is_some() {
      index = self.capacity.next_slot(index as u32) as usize;
    }
    (self.hashes[index], self.items[index], self.weights[index]) = (hash_code, Some(item), count);
    self.heap[0] = Some(index);
    self.heap_index[index] = Some(0);
    self.fix_heap_down(0);
  }

  fn fix_heap_down(&mut self, mut index: usize) {
    let heap_cap = self.capacity.adjusted_max() as usize;
    while index * 2 + 1 < heap_cap {
      let left = index * 2 + 1;
      let right = left + 1;
      let current_weight = self.heap[index].map_or(0, |slot| self.weights[slot]);
      let child = if right < heap_cap {
        match (self.heap[left], self.heap[right]) {
          | (None, _) => Some(left),
          | (_, None) => Some(right),
          | (Some(l), Some(r)) => {
            let (lw, rw) = (self.weights[l], self.weights[r]);
            if lw < rw {
              (current_weight > lw).then_some(left)
            } else {
              (current_weight > rw).then_some(right)
            }
          },
        }
      } else {
        self.heap[left].is_none_or(|l| current_weight > self.weights[l]).then_some(left)
      };
      let Some(next) = child else {
        break;
      };
      self.swap_heap_node(index, next);
      index = next;
    }
  }

  fn fix_heap_up(&mut self, mut index: usize) {
    while index > 0 {
      let parent = (index - 1) / 2;
      match (self.heap[index], self.heap[parent]) {
        | (Some(cur), Some(par)) if self.weights[cur] < self.weights[par] => {
          self.swap_heap_node(index, parent);
          index = parent;
        },
        | _ => break,
      }
    }
  }

  fn swap_heap_node(&mut self, a: usize, b: usize) {
    if let Some(slot_a) = self.heap[a] {
      self.heap_index[slot_a] = Some(b);
    }
    if let Some(slot_b) = self.heap[b] {
      self.heap_index[slot_b] = Some(a);
    }
    self.heap.swap(a, b);
  }
}

#[cfg_attr(
  not(test),
  expect(
    dead_code,
    reason = "the inbound compression checks the maximum itself and updates with borrowed items (#3491)"
  )
)]
impl<T: Eq + SketchHashable> HeavyHitters<T> {
  /// Creates a new heavy-hitter table tracking up to `max` items (`0` disables iteration).
  ///
  /// # Errors
  ///
  /// Returns [`HeavyHittersError::InvalidMax`] when `max` is neither `0` nor a power of two, or
  /// exceeds [`HeavyHitterCapacity::MAX_SUPPORTED`].
  pub(crate) fn new(max: u32) -> Result<Self, HeavyHittersError> {
    let Some(capacity) = HeavyHitterCapacity::new(max) else {
      return Err(HeavyHittersError::InvalidMax { max });
    };
    Ok(Self::with_capacity(capacity))
  }

  /// Returns the configured maximum number of exposed heavy hitters (`0` when disabled).
  #[must_use]
  pub(crate) const fn max(&self) -> u32 {
    self.capacity.max()
  }

  /// Attempts to record `item` with weight `count`.
  ///
  /// Returns `true` if `item` was newly admitted as a heavy hitter, or `false` if it was
  /// rejected or already present (in which case its weight is updated in place).
  pub(crate) fn update(&mut self, item: T, count: i64) -> bool {
    let admitted = self.reweigh(&item, count);
    if let Some(hash_code) = admitted {
      self.insert_known_new_heavy(hash_code, item, count);
    }
    admitted.is_some()
  }
}
