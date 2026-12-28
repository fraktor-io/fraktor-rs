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

use alloc::vec::Vec;
use core::cmp::Ordering;

use super::{insertion::insert_at, RebalanceMember, RegionEntry, VersionOrder};

/// The strategy that sharding uses by default, while `rebalance-absolute-limit` is 0
/// (`ShardCoordinator.scala:335-363`).
///
/// Upstream deprecates it in favor of [`LeastShardAllocationStrategy`](super::LeastShardAllocationStrategy). It
/// moves shards only from the region with the most of them, and only when the difference to the region with the
/// fewest is above a threshold. [`RegionEntry::most_suitable`] decides where a new shard goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DeprecatedLeastShardAllocationStrategy {
  rebalance_threshold: usize,
  max_simultaneous_rebalance: usize,
}

impl DeprecatedLeastShardAllocationStrategy {
  /// Creates the strategy. With 0 for one of the two values it never moves a shard.
  pub const fn new(rebalance_threshold: usize, max_simultaneous_rebalance: usize) -> Self {
    Self { rebalance_threshold, max_simultaneous_rebalance }
  }

  /// The shards to move in this round, the smallest ones of `S` first.
  ///
  /// `rebalance_in_progress` has the shards of earlier rounds that are still moving, each of them once. Upstream
  /// sorts shard ids by their UTF-16 code units, so a caller needs an `S` with that order to select the same shards.
  pub fn rebalance<R, V: VersionOrder, L: AsRef<[S]>, S: Ord + Clone>(
    &self,
    entries: &[RegionEntry<R, V, L>],
    members: &[RebalanceMember],
    rebalance_in_progress: &[S],
  ) -> Vec<S> {
    if rebalance_in_progress.len() >= self.max_simultaneous_rebalance
      || !RegionEntry::is_good_time_to_rebalance(entries, members)
    {
      return Vec::new();
    }
    let order = RegionEntry::sorted(entries);
    let fewest = entries[most_suitable_in(entries, &order)].shards().len();
    let most = movable(entries[most_movable(entries, &order, rebalance_in_progress)].shards(), rebalance_in_progress);
    let count = self.count(most.len(), fewest, rebalance_in_progress.len());
    if count == 0 {
      return Vec::new();
    }
    take_first(&most, &sorted_shards(&most), count)
  }

  /// How many shards move from a region with `most` movable shards (`ShardCoordinator.scala:352-359`).
  const fn count(&self, most: usize, fewest: usize, in_progress: usize) -> usize {
    let difference = most.saturating_sub(fewest);
    let above = difference.saturating_sub(self.rebalance_threshold);
    let free = self.max_simultaneous_rebalance.saturating_sub(in_progress);
    let step = if above < self.rebalance_threshold { above } else { self.rebalance_threshold };
    if step < free {
      step
    } else {
      free
    }
  }
}

/// The first region of the order with no better one behind it (`AbstractLeastShardAllocationStrategy.scala:82`), or 0
/// without a region.
fn most_suitable_in<R, V: VersionOrder, L: AsRef<[S]>, S>(entries: &[RegionEntry<R, V, L>], order: &[usize]) -> usize {
  if order.is_empty() {
    return 0;
  }
  let mut best = order[0];
  let mut index = 1;
  while index < order.len() {
    if matches!(entries[best].compare_suitability(&entries[order[index]]), Ordering::Greater) {
      best = order[index];
    }
    index += 1;
  }
  best
}

/// The first region of the order with the most shards that are not moving yet, or 0 without a region.
fn most_movable<R, V, L: AsRef<[S]>, S: PartialEq>(
  entries: &[RegionEntry<R, V, L>],
  order: &[usize],
  in_progress: &[S],
) -> usize {
  if order.is_empty() {
    return 0;
  }
  let mut place = order[0];
  let mut index = 1;
  while index < order.len() {
    if count_movable(entries[order[index]].shards(), in_progress) > count_movable(entries[place].shards(), in_progress)
    {
      place = order[index];
    }
    index += 1;
  }
  place
}

fn count_movable<S: PartialEq>(shards: &[S], in_progress: &[S]) -> usize {
  let mut count = 0;
  let mut index = 0;
  while index < shards.len() {
    if !in_progress.contains(&shards[index]) {
      count += 1;
    }
    index += 1;
  }
  count
}

/// The shards that are not moving yet.
fn movable<S: PartialEq + Clone>(shards: &[S], in_progress: &[S]) -> Vec<S> {
  let mut movable = Vec::new();
  let mut index = 0;
  while index < shards.len() {
    if !in_progress.contains(&shards[index]) {
      movable.push(shards[index].clone());
    }
    index += 1;
  }
  movable
}

/// The places of the shards, from the smallest shard to the largest.
///
/// An insertion sort, because Aeneas has no model of the sort of the standard library.
fn sorted_shards<S: Ord>(shards: &[S]) -> Vec<usize> {
  let mut order = Vec::new();
  let mut index = 0;
  while index < shards.len() {
    let place = place_of(shards, &order, index);
    order = insert_at(&order, place, index);
    index += 1;
  }
  order
}

fn place_of<S: Ord>(shards: &[S], order: &[usize], index: usize) -> usize {
  let mut place = order.len();
  while place > 0 && matches!(shards[order[place - 1]].cmp(&shards[index]), Ordering::Greater) {
    place -= 1;
  }
  place
}

/// The first `count` shards of the order.
fn take_first<S: Clone>(shards: &[S], order: &[usize], count: usize) -> Vec<S> {
  let mut first = Vec::new();
  let mut index = 0;
  while index < count && index < order.len() {
    first.push(shards[order[index]].clone());
    index += 1;
  }
  first
}
