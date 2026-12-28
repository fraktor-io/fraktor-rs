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
  DeprecatedLeastShardAllocationStrategy, HostStatus, RebalanceMember, RegionEntry,
};

use crate::support::{allocations, entries, ids, Entry, NEW, OLD, UP};

fn assert_round<const N: usize, const M: usize>(
  (threshold, max_simultaneous): (usize, usize),
  counts: &[usize],
  in_progress: [&str; N],
  moved: [&str; M],
) {
  let strategy = DeprecatedLeastShardAllocationStrategy::new(threshold, max_simultaneous);
  let result = strategy.rebalance(&entries(&allocations(counts)), &[UP, UP, UP], &ids(in_progress));
  assert_eq!(result, ids(moved));
}

#[test]
fn rebalance_shards_2_0_0_with_threshold_1() {
  assert_round((1, 10), &[2, 0, 0], [], ["001"]);
  assert_round((1, 10), &[2, 0, 0], ["001"], []);
}

#[test]
fn not_rebalance_when_difference_equals_threshold_1() {
  assert_round((1, 10), &[1, 1, 0], [], []);
}

#[test]
fn rebalance_shards_1_2_0_with_threshold_1() {
  assert_round((1, 10), &[1, 2, 0], [], ["002"]);
  assert_round((1, 10), &[1, 2, 0], ["002"], []);
}

#[test]
fn rebalance_shards_3_0_0_with_threshold_1() {
  assert_round((1, 10), &[3, 0, 0], [], ["001"]);
  assert_round((1, 10), &[3, 0, 0], ["001"], ["002"]);
}

#[test]
fn rebalance_shards_4_4_0_with_threshold_1() {
  assert_round((1, 10), &[4, 4, 0], [], ["001"]);
  assert_round((1, 10), &[4, 4, 0], ["001"], ["005"]);
}

#[test]
fn rebalance_shards_4_4_2_with_threshold_1() {
  assert_round((1, 10), &[4, 4, 2], [], ["001"]);
  assert_round((1, 10), &[4, 4, 2], ["001"], ["005"]);
}

#[test]
fn rebalance_shards_1_3_0_with_threshold_2() {
  assert_round((2, 10), &[1, 2, 0], [], []);
  assert_round((2, 10), &[1, 3, 0], [], ["002"]);
  assert_round((2, 10), &[1, 3, 0], ["002"], []);
}

#[test]
fn not_rebalance_when_difference_equals_threshold_2() {
  assert_round((2, 10), &[2, 2, 0], [], []);
}

#[test]
fn rebalance_shards_3_3_0_with_threshold_2() {
  assert_round((2, 10), &[3, 3, 0], [], ["001"]);
  assert_round((2, 10), &[3, 3, 0], ["001"], ["004"]);
  assert_round((2, 10), &[3, 3, 0], ["001", "004"], []);
}

#[test]
fn rebalance_shards_4_4_0_with_threshold_2() {
  assert_round((2, 10), &[4, 4, 0], [], ["001", "002"]);
  assert_round((2, 10), &[4, 4, 0], ["001", "002"], ["005", "006"]);
  assert_round((2, 10), &[4, 4, 0], ["001", "002", "005", "006"], []);
}

#[test]
fn rebalance_shards_5_5_0_with_threshold_2() {
  assert_round((2, 10), &[5, 5, 0], [], ["001", "002"]);
  assert_round((2, 10), &[5, 5, 0], ["001", "002"], ["006", "007"]);
  assert_round((2, 10), &[5, 5, 0], ["001", "002", "006", "007"], ["003"]);
}

#[test]
fn rebalance_shards_50_0_50_with_threshold_2() {
  assert_round((2, 100), &[50, 0, 50], [], ["001", "002"]);
  assert_round((2, 100), &[50, 0, 50], ["001", "002"], ["051", "052"]);
  assert_round((2, 100), &[50, 0, 50], ["001", "002", "051", "052"], ["003", "004"]);
}

#[test]
fn limit_number_of_simultaneous_rebalance_1_10_0() {
  assert_round((3, 2), &[1, 10, 0], [], ["002", "003"]);
  assert_round((3, 2), &[1, 10, 0], ["002", "003"], []);
}

#[test]
fn not_pick_shards_that_are_in_progress_10_0_0() {
  assert_round((3, 4), &[10, 0, 0], ["002", "003"], ["001", "004"]);
}

/// `ShardCoordinator.scala:361`: the ids are sorted before the first ones are taken.
#[test]
fn move_the_smallest_shards_first() {
  let shards = ids(["9", "10", "3", "1", "2"]);
  let regions =
    vec![RegionEntry::new(0, HostStatus::Up, OLD, &shards[..]), RegionEntry::new(1, HostStatus::Up, OLD, &shards[..0])];
  let strategy = DeprecatedLeastShardAllocationStrategy::new(2, 10);
  assert_eq!(strategy.rebalance(&regions, &[UP], &[]), ids(["1", "10"]));
}

#[test]
fn never_rebalance_with_zero_settings_or_without_regions() {
  assert_round((0, 10), &[9, 0, 0], [], []);
  assert_round((1, 0), &[9, 0, 0], [], []);
  assert_round((1, 10), &[], [], []);
}

fn assert_never(regions: &[Entry<'_>], members: &[RebalanceMember]) {
  let strategy = DeprecatedLeastShardAllocationStrategy::new(2, 100);
  for in_progress in [ids([]), ids(["001", "002"]), ids(["001", "002", "051", "052"])] {
    assert!(strategy.rebalance(regions, members, &in_progress).is_empty());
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
