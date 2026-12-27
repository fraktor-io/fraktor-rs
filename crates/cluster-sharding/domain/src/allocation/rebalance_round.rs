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

use super::{RebalanceMember, RegionEntry, VersionOrder};

/// One round of the rebalance, with the limits already in numbers of shards
/// (`LeastShardAllocationStrategy.scala:57-132`).
pub(super) struct RebalanceRound {
  pub(super) absolute_limit: usize,
  /// The fraction of all known shards that may move, rounded down.
  pub(super) relative_share: usize,
}

impl RebalanceRound {
  /// How many shards may move in this round: at least one (`LeastShardAllocationStrategy.scala:63-64`).
  pub(super) const fn limit(&self) -> usize {
    let lower = if self.relative_share < self.absolute_limit { self.relative_share } else { self.absolute_limit };
    if lower < 1 {
      1
    } else {
      lower
    }
  }

  /// The shards to move. Nothing moves while an earlier rebalance is in progress.
  pub(super) fn select<R, V: VersionOrder, L: AsRef<[S]>, S: Clone>(
    &self,
    entries: &[RegionEntry<R, V, L>],
    members: &[RebalanceMember],
    in_progress: &[S],
  ) -> Vec<S> {
    if !in_progress.is_empty() || !RegionEntry::is_good_time_to_rebalance(entries, members) {
      return Vec::new();
    }
    let shards = RegionEntry::count_shards(entries);
    if shards == 0 {
      return Vec::new();
    }
    let remainder = shards % entries.len();
    let optimal = shards / entries.len() + if remainder > 0 { 1 } else { 0 };
    let order = RegionEntry::sorted(entries);
    let excess = self.excess(entries, &order, optimal);
    if !excess.is_empty() {
      return excess;
    }
    self.fill_up(entries, &order, optimal)
  }

  /// First phase: what a region has above the optimal number (`LeastShardAllocationStrategy.scala:66-79`).
  fn excess<R, V, L: AsRef<[S]>, S: Clone>(
    &self,
    entries: &[RegionEntry<R, V, L>],
    order: &[usize],
    optimal: usize,
  ) -> Vec<S> {
    let limit = self.limit();
    let mut selected = Vec::new();
    let mut index = 0;
    while index < order.len() {
      let shards = entries[order[index]].shards();
      take_first(&mut selected, shards, shards.len().saturating_sub(optimal), limit);
      index += 1;
    }
    selected
  }

  /// Second phase: the optimal number is rounded up, so a region can still be two or more below it. As many shards
  /// as are missing there move, one from each region that has the optimal number
  /// (`LeastShardAllocationStrategy.scala:81-103`).
  fn fill_up<R, V, L: AsRef<[S]>, S: Clone>(
    &self,
    entries: &[RegionEntry<R, V, L>],
    order: &[usize],
    optimal: usize,
  ) -> Vec<S> {
    let missing = missing_shards(entries, optimal);
    let limit = self.limit();
    let count = if missing < limit { missing } else { limit };
    let mut selected = Vec::new();
    let mut index = 0;
    while index < order.len() {
      let shards = entries[order[index]].shards();
      let first = if shards.len() >= optimal { 1 } else { 0 };
      take_first(&mut selected, shards, first, count);
      index += 1;
    }
    selected
  }
}

/// How many shards are missing in the regions that are two or more below the optimal number.
fn missing_shards<R, V, L: AsRef<[S]>, S>(entries: &[RegionEntry<R, V, L>], optimal: usize) -> usize {
  let mut missing = 0_usize;
  let mut index = 0;
  while index < entries.len() {
    missing = missing.saturating_add(optimal.saturating_sub(1).saturating_sub(entries[index].shards().len()));
    index += 1;
  }
  missing
}

/// Adds the first `count` shards to `selected`, which never gets longer than `limit`.
fn take_first<S: Clone>(selected: &mut Vec<S>, shards: &[S], count: usize, limit: usize) {
  let mut index = 0;
  while index < count && index < shards.len() && selected.len() < limit {
    selected.push(shards[index].clone());
    index += 1;
  }
}
