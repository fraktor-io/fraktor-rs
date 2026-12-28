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

use fraktor_cluster_sharding_kernel_domain::allocation::{HostStatus, RebalanceMember, RegionEntry};

use crate::support::{allocations, entries, ids, Entry, Version, NEW, OLD, UP};

const STATUSES: [HostStatus; 9] = [
  HostStatus::Joining,
  HostStatus::WeaklyUp,
  HostStatus::Up,
  HostStatus::Leaving,
  HostStatus::Exiting,
  HostStatus::Down,
  HostStatus::Removed,
  HostStatus::PreparingForShutdown,
  HostStatus::ReadyForShutdown,
];

fn entry(status: HostStatus, version: Version, shards: &[String]) -> Entry<'_> {
  RegionEntry::new(0, status, version, shards)
}

/// `LeastShardAllocationStrategySpec.scala`, "allocate to region with least number of shards", and the same case of
/// `DeprecatedLeastShardAllocationStrategySpec.scala`: both strategies share the choice.
#[test]
fn allocate_to_the_region_with_the_least_number_of_shards() {
  let allocations = allocations(&[1, 1, 0]);
  assert_eq!(RegionEntry::most_suitable(&entries(&allocations)).map(|entry| *entry.region()), Some(2));
}

#[test]
fn the_first_of_equal_regions_takes_the_shard() {
  let allocations = allocations(&[2, 1, 1]);
  assert_eq!(RegionEntry::most_suitable(&entries(&allocations)).map(|entry| *entry.region()), Some(1));
}

#[test]
fn no_region_takes_a_shard_while_no_member_is_known() {
  assert!(RegionEntry::most_suitable::<String>(&Vec::<Entry<'_>>::new()).is_none());
}

/// `LeastShardAllocationStrategySpec.scala` and `DeprecatedLeastShardAllocationStrategySpec.scala`, "prefer least
/// shards, latest version, non downed, leaving or exiting nodes".
#[test]
fn prefer_least_shards_latest_version_and_nodes_that_stay() {
  let (one, two) = (ids(["ShardId1"]), ids(["ShardId2", "ShardId3"]));
  let mut regions = [
    RegionEntry::new("fewest", HostStatus::Up, NEW, [].as_slice()),
    RegionEntry::new("leaving", HostStatus::Leaving, OLD, [].as_slice()),
    RegionEntry::new("most", HostStatus::Up, NEW, two.as_slice()),
    RegionEntry::new("oldapp", HostStatus::Up, OLD, [].as_slice()),
    RegionEntry::new("oneshard", HostStatus::Up, NEW, one.as_slice()),
  ];
  regions.sort_by(RegionEntry::compare_suitability);
  assert_eq!(regions.map(|entry| *entry.region()), ["fewest", "oneshard", "most", "oldapp", "leaving"]);
}

#[test]
fn only_leaving_exiting_and_down_members_are_on_their_way_out() {
  let leaving = [HostStatus::Leaving, HostStatus::Exiting, HostStatus::Down];
  for status in STATUSES {
    assert_eq!(status.is_leaving(), leaving.contains(&status), "{status:?}");
    assert_eq!(status.is_joining(), [HostStatus::Joining, HostStatus::WeaklyUp].contains(&status), "{status:?}");
  }
}

/// `ClusterShardAllocationMixin.scala:50-54`: with different statuses neither the version nor the shards count.
#[test]
fn members_with_different_statuses_compare_only_by_whether_they_leave() {
  let two = ids(["001", "002"]);
  for status in STATUSES {
    for other in STATUSES.into_iter().filter(|other| *other != status) {
      let expected = status.is_leaving().cmp(&other.is_leaving());
      for (version, other_version) in [(OLD, NEW), (NEW, OLD), (OLD, OLD)] {
        for (shards, other_shards) in [(&two[..], &two[..0]), (&two[..0], &two[..]), (&two[..], &two[..])] {
          let comparison =
            entry(status, version, shards).compare_suitability(&entry(other, other_version, other_shards));
          assert_eq!(comparison, expected, "{status:?} and {other:?}");
        }
      }
    }
  }
}

/// The comparison is no consistent order: `joining` equals both others, and they differ.
#[test]
fn the_first_of_three_regions_without_a_consistent_order_keeps_its_place() {
  let shards = ids(["001"]);
  let joining = RegionEntry::new("joining", HostStatus::Joining, OLD, &shards[..]);
  let old = RegionEntry::new("old", HostStatus::Up, OLD, &shards[..]);
  let new = RegionEntry::new("new", HostStatus::Up, NEW, &shards[..]);
  assert_eq!(joining.compare_suitability(&old), Ordering::Equal);
  assert_eq!(joining.compare_suitability(&new), Ordering::Equal);
  assert_eq!(old.compare_suitability(&new), Ordering::Greater);

  let best = |regions: &[RegionEntry<&'static str, Version, &[String]>]| {
    RegionEntry::most_suitable(regions).map(|entry| *entry.region())
  };
  assert_eq!(best(&[joining, old, new]), Some("joining"));
  assert_eq!(best(&[old, joining, new]), Some("new"));
  assert_eq!(best(&[old, new, joining]), Some("new"));
}

#[test]
fn it_is_a_good_time_to_rebalance_only_without_an_update_and_without_members_in_the_way() {
  let regions = allocations(&[1, 1]);
  let good = |members: &[RebalanceMember]| RegionEntry::is_good_time_to_rebalance(&entries(&regions), members);
  assert!(good(&[]));
  assert!(good(&[UP, UP]));
  assert!(!good(&[UP, RebalanceMember::new(HostStatus::Up, true, true)]));
  assert!(good(&[UP, RebalanceMember::new(HostStatus::Up, false, true)]));
  for status in STATUSES {
    assert_eq!(good(&[UP, RebalanceMember::new(status, true, false)]), !status.is_joining(), "{status:?}");
    assert!(good(&[UP, RebalanceMember::new(status, false, false)]), "{status:?}");
  }
  let update = [entry(HostStatus::Up, OLD, &[]), entry(HostStatus::Up, OLD, &[]), entry(HostStatus::Up, NEW, &[])];
  assert!(!RegionEntry::is_good_time_to_rebalance(&update, &[UP]));
  assert!(!RegionEntry::is_good_time_to_rebalance(&Vec::<Entry<'_>>::new(), &[UP]));
}
