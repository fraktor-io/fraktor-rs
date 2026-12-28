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

use fraktor_distributed_data_kernel_domain::version_vector::{Version, VersionCounter, VersionOrdering, VersionVector};

use crate::support::{Node, NODE_1, NODE_2, NODE_3, NODE_4};

/// The one counter of a process, with the `+` of the original.
#[derive(Default)]
struct Writes(VersionCounter);

impl Writes {
  fn next(&mut self) -> Version {
    self.0.take()
  }

  fn on(&mut self, vector: &VersionVector<Node>, nodes: &[Node]) -> VersionVector<Node> {
    let mut written = vector.clone();
    for node in nodes {
      written.increment(*node, self.next());
    }
    written
  }
}

fn merged(mine: &VersionVector<Node>, theirs: &VersionVector<Node>) -> VersionVector<Node> {
  let mut result = mine.clone();
  result.merge(theirs);
  result
}

fn version(value: i64) -> Version {
  Version::new(value)
}

fn vector(versions: &[(Node, i64)]) -> VersionVector<Node> {
  versions.iter().map(|(node, value)| (*node, version(*value))).collect()
}

const EMPTY: VersionVector<Node> = VersionVector::new();

#[test]
fn have_zero_versions_when_created() {
  assert_eq!(EMPTY.len(), 0);
  assert!(EMPTY.is_empty());
  assert_eq!(EMPTY, VersionVector::default());
}

#[test]
fn not_happen_before_itself() {
  assert!(!EMPTY.is_concurrent(&EMPTY));
  assert!(!EMPTY.is_before(&EMPTY));
  assert!(EMPTY.is_same(&EMPTY));
}

#[test]
fn increment_correctly() {
  let mut writes = Writes::default();
  let vv2 = writes.on(&EMPTY, &[NODE_1]);
  assert!(vv2.version_at(&NODE_1) > EMPTY.version_at(&NODE_1));
  let vv3 = writes.on(&vv2, &[NODE_1]);
  assert!(vv3.version_at(&NODE_1) > vv2.version_at(&NODE_1));

  let vv4 = writes.on(&vv3, &[NODE_2]);
  assert_eq!(vv4.version_at(&NODE_1), vv3.version_at(&NODE_1));
  assert!(vv4.version_at(&NODE_2) > vv3.version_at(&NODE_2));
}

#[test]
fn pass_misc_comparison_test_1() {
  let mut writes = Writes::default();
  let first = writes.on(&EMPTY, &[NODE_1, NODE_2, NODE_1]);
  let second = writes.on(&EMPTY, &[NODE_1, NODE_2, NODE_1]);
  assert!(!first.is_concurrent(&second));
}

#[test]
fn pass_misc_comparison_test_2() {
  let mut writes = Writes::default();
  let first = writes.on(&EMPTY, &[NODE_1, NODE_2, NODE_1]);
  let second = writes.on(&EMPTY, &[NODE_1, NODE_2, NODE_1, NODE_3]);
  assert!(first.is_before(&second));
}

#[test]
fn pass_misc_comparison_test_3() {
  let mut writes = Writes::default();
  let first = writes.on(&EMPTY, &[NODE_1]);
  let second = writes.on(&EMPTY, &[NODE_2]);
  assert!(first.is_concurrent(&second));
}

#[test]
fn pass_misc_comparison_test_4() {
  let mut writes = Writes::default();
  let first = writes.on(&EMPTY, &[NODE_1, NODE_2, NODE_1]);
  let second = writes.on(&EMPTY, &[NODE_1, NODE_1, NODE_3]);
  assert!(first.is_concurrent(&second));
}

#[test]
fn pass_misc_comparison_test_5() {
  let mut writes = Writes::default();
  let first = writes.on(&EMPTY, &[NODE_2, NODE_2]);
  let second = writes.on(&EMPTY, &[NODE_1, NODE_2, NODE_2, NODE_3]);
  assert!(first.is_before(&second));
  assert!(second.is_after(&first));
}

#[test]
fn pass_misc_comparison_test_6() {
  let mut writes = Writes::default();
  let first = writes.on(&EMPTY, &[NODE_1, NODE_2]);
  let second = writes.on(&EMPTY, &[NODE_1, NODE_1]);
  assert!(first.is_concurrent(&second));
  assert!(second.is_concurrent(&first));
}

/// Two histories that part after the writes of node 1, node 2 and node 2.
fn parted(writes: &mut Writes) -> (VersionVector<Node>, VersionVector<Node>) {
  let common = writes.on(&EMPTY, &[NODE_1, NODE_2, NODE_2]);
  (writes.on(&common, &[NODE_3]), writes.on(&common, &[NODE_2, NODE_2]))
}

#[test]
fn pass_misc_comparison_test_7() {
  let (first, second) = parted(&mut Writes::default());
  assert!(first.is_concurrent(&second));
  assert!(second.is_concurrent(&first));
}

#[test]
fn pass_misc_comparison_test_8() {
  let mut writes = Writes::default();
  let common = writes.on(&EMPTY, &[NODE_1, NODE_3]);
  let first = writes.on(&common, &[NODE_2]);
  let second = writes.on(&common, &[NODE_3]);
  assert!(second.is_concurrent(&first));
  assert!(first.is_concurrent(&second));
}

/// Both merges name every node, come after both vectors, and are the same.
fn assert_merges(first: &VersionVector<Node>, second: &VersionVector<Node>, nodes: &[Node]) {
  let (one, other) = (merged(first, second), merged(second, first));
  for merge in [&one, &other] {
    assert_eq!(merge.len(), nodes.len());
    assert!(nodes.iter().all(|node| merge.contains(node)));
    assert!(first.is_before(merge));
    assert!(second.is_before(merge));
  }
  assert!(one.is_same(&other));
  assert_eq!(one, other);
}

#[test]
fn correctly_merge_two_version_vectors() {
  let (first, second) = parted(&mut Writes::default());
  assert_merges(&second, &first, &[NODE_1, NODE_2, NODE_3]);
}

#[test]
fn correctly_merge_two_disjoint_version_vectors() {
  let mut writes = Writes::default();
  let first = writes.on(&EMPTY, &[NODE_1, NODE_2, NODE_2, NODE_3]);
  let second = writes.on(&EMPTY, &[NODE_4, NODE_4]);
  assert_merges(&second, &first, &[NODE_1, NODE_2, NODE_3, NODE_4]);
}

#[test]
fn pass_blank_version_vector_incrementing() {
  let mut writes = Writes::default();
  let first = writes.on(&EMPTY, &[NODE_1]);
  let second = writes.on(&EMPTY, &[NODE_2]);
  assert!(first.is_after(&EMPTY));
  assert!(second.is_after(&EMPTY));
  assert!(!second.is_after(&first));
  assert!(!first.is_after(&second));
}

#[test]
fn pass_merging_behavior() {
  let mut writes = Writes::default();
  let a1 = writes.on(&EMPTY, &[NODE_1]);
  let b1 = writes.on(&EMPTY, &[NODE_2]);
  let a2 = writes.on(&a1, &[NODE_1]);
  let c1 = writes.on(&merged(&a2, &b1), &[NODE_3]);
  assert!(c1.is_after(&a2));
  assert!(c1.is_after(&b1));
}

#[test]
fn a_merge_reports_whether_it_changed_the_vector() {
  let mut mine = vector(&[(NODE_1, 1), (NODE_3, 5)]);
  assert!(!mine.merge(&EMPTY));
  assert!(!mine.merge(&vector(&[(NODE_3, 4)])));
  assert!(!mine.merge(&mine.clone()));
  assert!(mine.merge(&vector(&[(NODE_2, 2), (NODE_3, 4), (NODE_4, 6)])));
  assert!(mine.merge(&vector(&[(NODE_1, 7)])));
  assert_eq!(mine, vector(&[(NODE_1, 7), (NODE_2, 2), (NODE_3, 5), (NODE_4, 6)]));
}

#[test]
fn pruning_moves_the_history_of_the_removed_node() {
  let mut pruned = vector(&[(NODE_1, 1), (NODE_2, 2), (NODE_3, 3)]);
  assert!(pruned.contains(&NODE_1));
  pruned.prune(&NODE_1, NODE_2, version(4));
  assert_eq!(pruned, vector(&[(NODE_2, 4), (NODE_3, 3)]));
  pruned.prune(&NODE_1, NODE_1, version(5));
  assert_eq!(pruned, vector(&[(NODE_1, 5), (NODE_2, 4), (NODE_3, 3)]));
  assert!(pruned.pruning_cleanup(&NODE_1));
  assert!(!pruned.pruning_cleanup(&NODE_1));
  assert_eq!(pruned, vector(&[(NODE_2, 4), (NODE_3, 3)]));
}

#[test]
fn the_nodes_come_in_their_order_and_the_last_version_of_a_node_counts() {
  let vv = vector(&[(NODE_3, 9), (NODE_1, 2), (NODE_3, 1), (NODE_2, 5)]);
  assert_eq!(vv.modified_by_nodes().collect::<Vec<_>>(), [&NODE_1, &NODE_2, &NODE_3]);
  assert_eq!(vv.iter().collect::<Vec<_>>(), [(&NODE_1, version(2)), (&NODE_2, version(5)), (&NODE_3, version(1))]);
}

#[test]
fn a_restarted_node_is_another_node() {
  let restarted = Node { uid: -1, ..NODE_1 };
  let vv = vector(&[(NODE_1, 1), (restarted, 2)]);
  assert_eq!(vv.modified_by_nodes().collect::<Vec<_>>(), [&restarted, &NODE_1]);
  assert_eq!(vv.compare(&vector(&[(NODE_1, 1)])), VersionOrdering::After);
}

/// Every way that `VersionVector.scala:307-319` and `:370-390` go through.
#[test]
fn a_merge_drops_a_version_of_zero_that_only_the_smaller_or_calling_vector_has() {
  type Versions = &'static [(Node, i64)];
  let cases: [(Versions, Versions, Versions); 13] = [
    // One node each: both stay.
    (&[(NODE_1, 0)], &[(NODE_2, -1)], &[(NODE_1, 0), (NODE_2, -1)]),
    (&[(NODE_1, -2)], &[(NODE_1, -1)], &[(NODE_1, -1)]),
    // Several nodes in `that`: what only `self` has must be above 0.
    (&[(NODE_1, 0)], &[(NODE_2, 0), (NODE_3, 5)], &[(NODE_2, 0), (NODE_3, 5)]),
    (&[(NODE_1, -1), (NODE_4, 1)], &[(NODE_2, 0), (NODE_3, 5)], &[(NODE_2, 0), (NODE_3, 5), (NODE_4, 1)]),
    (&[(NODE_1, 0), (NODE_2, 3)], &[(NODE_1, -1), (NODE_3, 5)], &[(NODE_1, 0), (NODE_2, 3), (NODE_3, 5)]),
    // One node in `that` and several in `self`: it must be above 0, or known.
    (&[(NODE_1, 0), (NODE_2, 3)], &[(NODE_3, 0)], &[(NODE_1, 0), (NODE_2, 3)]),
    (&[(NODE_1, -1), (NODE_2, 3)], &[(NODE_1, 0)], &[(NODE_1, 0), (NODE_2, 3)]),
    // An empty vector takes everything.
    (&[], &[(NODE_1, 0), (NODE_2, -1)], &[(NODE_1, 0), (NODE_2, -1)]),
    (&[], &[(NODE_1, 0)], &[(NODE_1, 0)]),
    // An empty `that`: the version of a lone node must be above 0, several nodes stay.
    (&[(NODE_1, 0)], &[], &[]),
    (&[(NODE_1, -1)], &[], &[]),
    (&[(NODE_1, 1)], &[], &[(NODE_1, 1)]),
    (&[(NODE_1, 0), (NODE_2, -1)], &[], &[(NODE_1, 0), (NODE_2, -1)]),
  ];
  for (mine, theirs, expected) in cases {
    let mut now = vector(mine);
    let changed = now.merge(&vector(theirs));
    assert_eq!(now, vector(expected), "{mine:?} and {theirs:?}");
    assert_eq!(changed, now != vector(mine), "{mine:?} and {theirs:?}");
  }
}

/// A node with a version is above a node without one, whatever the number (`VersionVector.scala:226-233`).
#[test]
fn a_version_of_zero_is_a_version() {
  let zero = vector(&[(NODE_1, 0)]);
  assert!(zero.is_after(&EMPTY));
  assert!(vector(&[(NODE_1, i64::MIN)]).is_after(&EMPTY));
  assert!(zero.is_concurrent(&vector(&[(NODE_2, 5)])));
  assert_eq!(zero.version_at(&NODE_1), Some(version(0)));
}

#[test]
fn a_counter_starts_at_1_and_counts_up() {
  let mut writes = Writes::default();
  assert_eq!([writes.next(), writes.next(), writes.next()], [version(1), version(2), version(3)]);
}
