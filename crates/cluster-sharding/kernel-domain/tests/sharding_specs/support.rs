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

use core::cmp::Ordering;
use std::collections::BTreeSet;

use fraktor_cluster_sharding_kernel_domain::allocation::{HostStatus, RebalanceMember, RegionEntry, VersionOrder};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Version(pub(crate) [u8; 3]);

impl VersionOrder for Version {
  fn compare_version(&self, other: &Self) -> Ordering {
    self.0.cmp(&other.0)
  }
}

pub(crate) const OLD: Version = Version([1, 0, 0]);
pub(crate) const NEW: Version = Version([1, 0, 1]);

/// The shards of every region, in the order of the regions.
pub(crate) type Allocations = Vec<Vec<String>>;
pub(crate) type Entry<'a> = RegionEntry<usize, Version, &'a [String]>;

pub(crate) const UP: RebalanceMember = RebalanceMember::new(HostStatus::Up, true, false);

/// Regions with these numbers of shards. The shards have the ids `001`, `002` and so on over all regions.
pub(crate) fn allocations(counts: &[usize]) -> Allocations {
  let mut ids = (1..).map(|n| format!("{n:03}"));
  counts.iter().map(|count| ids.by_ref().take(*count).collect()).collect()
}

/// One entry of an `Up` member with the old version for each region.
pub(crate) fn entries(allocations: &Allocations) -> Vec<Entry<'_>> {
  allocations
    .iter()
    .enumerate()
    .map(|(region, shards)| RegionEntry::new(region, HostStatus::Up, OLD, shards.as_slice()))
    .collect()
}

pub(crate) fn ids<const N: usize>(ids: [&str; N]) -> Vec<String> {
  ids.map(String::from).to_vec()
}

/// Takes the shards away from their regions and gives each of them, in the order of the ids, to the most suitable one.
pub(crate) fn after_rebalance(allocations: &Allocations, rebalance: &[String]) -> Allocations {
  let moved: BTreeSet<String> = rebalance.iter().cloned().collect();
  let mut next: Allocations =
    allocations.iter().map(|shards| shards.iter().filter(|shard| !moved.contains(*shard)).cloned().collect()).collect();
  for shard in moved {
    let region = *RegionEntry::most_suitable(&entries(&next)).expect("there is a region").region();
    next[region].push(shard);
  }
  next
}

pub(crate) fn counts(allocations: &Allocations) -> Vec<usize> {
  allocations.iter().map(Vec::len).collect()
}
