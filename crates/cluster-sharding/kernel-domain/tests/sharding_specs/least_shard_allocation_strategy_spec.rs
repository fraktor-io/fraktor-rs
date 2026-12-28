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

use fraktor_cluster_sharding_kernel_domain::allocation::{
  HostStatus, LeastShardAllocationStrategy, RebalanceMember, RegionEntry,
};

use crate::support::{after_rebalance, allocations, counts, entries, ids, Allocations, Entry, NEW, OLD, UP};

const WITHOUT_LIMITS: LeastShardAllocationStrategy = LeastShardAllocationStrategy::new(1000, 1.0);

fn rebalance(strategy: LeastShardAllocationStrategy, allocations: &Allocations) -> Vec<String> {
  strategy.rebalance(&entries(allocations), &[UP, UP, UP], &[])
}

fn assert_round<const N: usize>(
  strategy: LeastShardAllocationStrategy,
  allocations: &Allocations,
  moved: [&str; N],
  after: [usize; 3],
) -> Allocations {
  let result = rebalance(strategy, allocations);
  assert_eq!(result, ids(moved));
  let next = after_rebalance(allocations, &result);
  assert_eq!(counts(&next), after);
  next
}

#[test]
fn rebalance_shards_1_2_0() {
  assert_round(WITHOUT_LIMITS, &allocations(&[1, 2, 0]), ["002"], [1, 1, 1]);
}

#[test]
fn rebalance_shards_2_0_0() {
  assert_round(WITHOUT_LIMITS, &allocations(&[2, 0, 0]), ["001"], [1, 1, 0]);
}

#[test]
fn not_rebalance_shards_1_1_0() {
  assert_round(WITHOUT_LIMITS, &allocations(&[1, 1, 0]), [], [1, 1, 0]);
}

#[test]
fn rebalance_shards_3_0_0() {
  assert_round(WITHOUT_LIMITS, &allocations(&[3, 0, 0]), ["001", "002"], [1, 1, 1]);
}

#[test]
fn rebalance_shards_4_4_0() {
  assert_round(WITHOUT_LIMITS, &allocations(&[4, 4, 0]), ["001", "005"], [3, 3, 2]);
}

#[test]
fn rebalance_shards_4_4_2() {
  assert_round(WITHOUT_LIMITS, &allocations(&[4, 4, 2]), ["001"], [3, 4, 3]);
}

#[test]
fn rebalance_shards_5_5_0() {
  let next = assert_round(WITHOUT_LIMITS, &allocations(&[5, 5, 0]), ["001", "006"], [4, 4, 2]);
  assert_round(WITHOUT_LIMITS, &next, ["002"], [3, 4, 3]);
}

/// The title upstream is "[50, 50, 0]", its allocations are 50, 0 and 50.
#[test]
fn rebalance_shards_50_50_0() {
  let start = allocations(&[50, 0, 50]);
  let first = rebalance(WITHOUT_LIMITS, &start);
  let expected: Vec<String> = (1..=16).chain(51..=66).map(|n| format!("{n:03}")).collect();
  assert_eq!(first, expected);
  let next = after_rebalance(&start, &first);
  let mut after = counts(&next);
  after.sort_unstable();
  assert_eq!(after, [32, 34, 34]);

  let second = rebalance(WITHOUT_LIMITS, &next);
  assert_eq!(second, ids(["017"]));
  let mut after = counts(&after_rebalance(&next, &second));
  after.sort_unstable();
  assert_eq!(after, [33, 33, 34]);
}

#[test]
fn respect_absolute_limit_of_number_shards() {
  let strategy = LeastShardAllocationStrategy::new(3, 1.0);
  assert_round(strategy, &allocations(&[1, 9, 0]), ["002", "003", "004"], [2, 6, 2]);
}

#[test]
fn respect_relative_limit_of_number_shards() {
  let strategy = LeastShardAllocationStrategy::new(5, 0.3);
  assert_round(strategy, &allocations(&[1, 9, 0]), ["002", "003", "004"], [2, 6, 2]);
}

/// `LeastShardAllocationStrategy.scala:63-64`: `max(1, …)` stands around both limits.
#[test]
fn one_shard_may_move_whatever_the_limits_are() {
  for (absolute, relative) in [(0, 1.0), (5, 0.0), (5, -1.0), (5, f64::NAN), (5, f64::NEG_INFINITY), (5, 0.09)] {
    let strategy = LeastShardAllocationStrategy::new(absolute, relative);
    assert_round(strategy, &allocations(&[1, 9, 0]), ["002"], [1, 8, 1]);
  }
  let strategy = LeastShardAllocationStrategy::new(2, f64::INFINITY);
  assert_round(strategy, &allocations(&[1, 9, 0]), ["002", "003"], [2, 7, 1]);
}

#[test]
fn not_rebalance_when_in_progress() {
  let allocations = allocations(&[10, 0, 0]);
  let result = WITHOUT_LIMITS.rebalance(&entries(&allocations), &[UP], &ids(["002", "003"]));
  assert!(result.is_empty());
}

#[test]
fn not_rebalance_without_regions_or_without_shards() {
  assert!(rebalance(WITHOUT_LIMITS, &allocations(&[])).is_empty());
  assert!(rebalance(WITHOUT_LIMITS, &allocations(&[0, 0])).is_empty());
}

fn assert_never(regions: &[Entry<'_>], members: &[RebalanceMember]) {
  for in_progress in [ids([]), ids(["001", "002"]), ids(["001", "002", "051", "052"])] {
    assert!(WITHOUT_LIMITS.rebalance(regions, members, &in_progress).is_empty());
  }
}

#[test]
fn not_rebalance_when_rolling_update_in_progress() {
  let allocations = allocations(&[5, 5, 0]);
  let regions = [(0, OLD), (1, NEW), (2, OLD)]
    .map(|(region, version)| RegionEntry::new(region, HostStatus::Up, version, &allocations[region][..]));
  assert_never(&regions, &[UP, UP, UP]);
}

#[test]
fn not_rebalance_when_regions_are_unreachable() {
  let allocations = allocations(&[5, 5, 0]);
  assert_never(&entries(&allocations), &[UP, RebalanceMember::new(HostStatus::Up, true, true), UP]);
}

#[test]
fn not_rebalance_when_members_are_joining_dc() {
  let allocations = allocations(&[5, 5, 0]);
  let mut regions = entries(&allocations);
  regions[1] = RegionEntry::new(1, HostStatus::Joining, OLD, &allocations[1][..]);
  assert_never(&regions, &[UP, RebalanceMember::new(HostStatus::Joining, true, false), UP]);
}
