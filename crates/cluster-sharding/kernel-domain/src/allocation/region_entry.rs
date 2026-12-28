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

use super::{insertion::insert_at, suitability::Suitability, HostStatus, RebalanceMember, VersionOrder};

/// A region with its member and its shards, in the order in which they were allocated
/// (`ClusterShardAllocationMixin.scala:44`).
///
/// A caller leaves out a region whose member it does not know yet (`ClusterShardAllocationMixin.scala:108-111`).
/// All three parts may be references: `L` is anything that shows the shards as a slice, such as `&[ShardId]`.
#[derive(Clone, Copy, Debug)]
pub struct RegionEntry<R, V, L> {
  region: R,
  status: HostStatus,
  app_version: V,
  shards: L,
}

impl<R, V, L> RegionEntry<R, V, L> {
  /// Creates the entry of a region.
  pub const fn new(region: R, status: HostStatus, app_version: V, shards: L) -> Self {
    Self { region, status, app_version, shards }
  }

  /// The region.
  pub const fn region(&self) -> &R {
    &self.region
  }

  /// The shards of the region.
  pub fn shards<S>(&self) -> &[S]
  where
    L: AsRef<[S]>,
  {
    self.shards.as_ref()
  }

  /// Compares two regions. `Less` means that `self` is the better place for a new shard
  /// (`ClusterShardAllocationMixin.scala:46-62`).
  ///
  /// A member that does not leave comes before one that does. Between members of the same status the newer version
  /// comes first, and then the smaller number of shards. Members of different statuses that both leave, or both
  /// stay, compare as equal, whatever their versions and shards are. So this is not an order that a sort of the
  /// standard library accepts.
  pub fn compare_suitability<S>(&self, other: &Self) -> Ordering
  where
    V: VersionOrder,
    L: AsRef<[S]>,
  {
    let comparison = Suitability {
      status: self.status,
      other_status: other.status,
      other_version: other.app_version.compare_version(&self.app_version),
      shards: self.shards().len(),
      other_shards: other.shards().len(),
    };
    comparison.compare()
  }

  /// The region that takes a new shard, or `None` without a region
  /// (`AbstractLeastShardAllocationStrategy.scala:80-84`).
  ///
  /// It is the smallest one in [`compare_suitability`](Self::compare_suitability). The search goes from the first
  /// entry to the last and changes its choice only for a strictly better one, so the order of the entries decides
  /// between equal ones. `None` means that no member of a region is known yet, and the caller asks again later
  /// (`AbstractLeastShardAllocationStrategy.scala:70-73`).
  pub fn most_suitable<S>(entries: &[Self]) -> Option<&Self>
  where
    V: VersionOrder,
    L: AsRef<[S]>,
  {
    if entries.is_empty() {
      return None;
    }
    let mut best = 0;
    let mut index = 1;
    while index < entries.len() {
      if matches!(entries[best].compare_suitability(&entries[index]), Ordering::Greater) {
        best = index;
      }
      index += 1;
    }
    Some(&entries[best])
  }

  /// The places of the entries, from the best one for a new shard to the worst, with equal ones in their old order.
  ///
  /// An insertion sort: every entry goes behind the last one that is not worse. It ends for every comparison, also
  /// for one that is not a consistent order.
  pub(super) fn sorted<S>(entries: &[Self]) -> Vec<usize>
  where
    V: VersionOrder,
    L: AsRef<[S]>,
  {
    let mut order = Vec::new();
    let mut index = 0;
    while index < entries.len() {
      let place = Self::place_in(entries, &order, index);
      order = insert_at(&order, place, index);
      index += 1;
    }
    order
  }

  /// Behind the last entry of the order that is not worse than the one at `index`.
  fn place_in<S>(entries: &[Self], order: &[usize], index: usize) -> usize
  where
    V: VersionOrder,
    L: AsRef<[S]>,
  {
    let mut place = order.len();
    while place > 0 && matches!(entries[order[place - 1]].compare_suitability(&entries[index]), Ordering::Greater) {
      place -= 1;
    }
    place
  }

  /// Whether a rebalance may start (`ClusterShardAllocationMixin.scala:77-97`): there is a region, all regions run
  /// the same version, and no member of the data center is unreachable or joining.
  ///
  /// `members` are all members of the cluster state, so the members of the regions are among them
  /// (`ClusterShardAllocationMixin.scala:100-111`).
  pub fn is_good_time_to_rebalance(entries: &[Self], members: &[RebalanceMember]) -> bool
  where
    V: VersionOrder,
  {
    !entries.is_empty() && Self::run_one_version(entries) && !is_blocked(members)
  }

  fn run_one_version(entries: &[Self]) -> bool
  where
    V: VersionOrder,
  {
    let mut index = 0;
    while index < entries.len() {
      if !entries[index].runs_version_of(&entries[0]) {
        return false;
      }
      index += 1;
    }
    true
  }

  fn runs_version_of(&self, other: &Self) -> bool
  where
    V: VersionOrder,
  {
    matches!(self.app_version.compare_version(&other.app_version), Ordering::Equal)
  }

  /// The number of shards of all entries.
  pub(super) fn count_shards<S>(entries: &[Self]) -> usize
  where
    L: AsRef<[S]>,
  {
    let mut count = 0_usize;
    let mut index = 0;
    while index < entries.len() {
      count = count.saturating_add(entries[index].shards().len());
      index += 1;
    }
    count
  }
}

fn is_blocked(members: &[RebalanceMember]) -> bool {
  let mut index = 0;
  while index < members.len() {
    if members[index].blocks_rebalance() {
      return true;
    }
    index += 1;
  }
  false
}
