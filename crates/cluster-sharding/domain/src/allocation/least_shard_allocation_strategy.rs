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

use super::{rebalance_round::RebalanceRound, RebalanceMember, RegionEntry, VersionOrder};

/// Allocates new shards to the region with the fewest shards, and moves shards from the regions with the most
/// (`LeastShardAllocationStrategy.scala:33-136`).
///
/// It reaches the best balance in one or two rounds, unless the limits spread it over more. While one rebalance is
/// in progress, it starts no other. [`RegionEntry::most_suitable`] decides where a new shard goes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LeastShardAllocationStrategy {
  absolute_limit: usize,
  relative_limit: f64,
}

impl LeastShardAllocationStrategy {
  /// Creates the strategy with the limits of one round.
  ///
  /// The lower one of `absolute_limit` shards and the fraction `relative_limit` of all known shards counts, but at
  /// least one shard may move. So every pair of values is a valid setting, also zero, a negative fraction and `NaN`
  /// (`LeastShardAllocationStrategy.scala:63-64`).
  pub const fn new(absolute_limit: usize, relative_limit: f64) -> Self {
    Self { absolute_limit, relative_limit }
  }

  /// The shards to move in this round.
  ///
  /// `rebalance_in_progress` has the shards of earlier rounds that are still moving.
  pub fn rebalance<R, V: VersionOrder, L: AsRef<[S]>, S: Clone>(
    &self,
    entries: &[RegionEntry<R, V, L>],
    members: &[RebalanceMember],
    rebalance_in_progress: &[S],
  ) -> Vec<S> {
    let shards = RegionEntry::count_shards(entries);
    // A cast from a float rounds toward zero, saturates and turns `NaN` into 0, as `toInt` does.
    let relative_share = (self.relative_limit * shards as f64) as usize;
    let round = RebalanceRound { absolute_limit: self.absolute_limit, relative_share };
    round.select(entries, members, rebalance_in_progress)
  }
}
