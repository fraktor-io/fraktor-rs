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

//! `MemberOrderingSpec.scala`. The cases of the leader order come with the leader.

use std::{
  cmp::Ordering,
  collections::BTreeSet,
  hash::{BuildHasher, RandomState},
};

use fraktor_cluster_kernel_domain::member::{Member, MemberStatus, NodeKey};

use crate::support::{joining, node, with_status, Node};

fn m(host: &'static str, port: u16, status: MemberStatus) -> Member<Node> {
  with_status(&joining(node(host, port, 0), "default"), status)
}

/// Lines 32-45.
#[test]
fn order_members_by_host_and_port() {
  let members = BTreeSet::from([
    m("darkstar", 1112, MemberStatus::Up),
    m("darkstar", 1113, MemberStatus::Joining),
    m("darkstar", 1111, MemberStatus::Up),
  ]);
  let ports: Vec<u16> = members.iter().map(|member| member.node().port).collect();
  assert_eq!(ports, [1111, 1112, 1113]);
}

/// Lines 47-62.
#[test]
fn be_sorted_by_address_correctly() {
  let expected = [("host1", 9000), ("host1", 10000), ("host2", 8000), ("host2", 9000), ("host2", 10000)]
    .map(|(host, port)| m(host, port, MemberStatus::Up));
  for rotation in 0..expected.len() {
    let mut shuffled = expected.clone();
    shuffled.rotate_left(rotation);
    shuffled.swap(0, 3);
    let set: BTreeSet<_> = shuffled.iter().cloned().collect();
    assert_eq!(set.into_iter().collect::<Vec<_>>(), expected);
    shuffled.sort();
    assert_eq!(shuffled, expected);
  }
}

/// Lines 64-84.
#[test]
fn have_stable_equals_and_hash_code() {
  let m1 = m("host1", 9000, MemberStatus::Joining);
  let m11 = joining(node("host1", 9000, -3), "default");
  let m2 = m1.copy_status(MemberStatus::Up).unwrap();
  let m22 = m11.copy_status(MemberStatus::Up).unwrap();
  let m3 = m("host1", 10000, MemberStatus::Up);
  let hasher = RandomState::new();

  assert_eq!(m1, m2);
  assert_eq!(hasher.hash_one(&m1), hasher.hash_one(&m2));
  assert_ne!(m3, m2);
  assert_ne!(m3, m1);
  assert_eq!(m11, m22);
  assert_eq!(hasher.hash_one(&m11), hasher.hash_one(&m22));
  assert_ne!(m1, m11, "different uid");
  assert_ne!(m2, m22, "different uid");
}

/// Lines 86-102.
#[test]
fn have_consistent_ordering_and_equals() {
  let x = m("host1", 9001, MemberStatus::Exiting);
  let y = m("host1", 9001, MemberStatus::Removed);
  let z = m("host1", 9002, MemberStatus::Up);
  assert_eq!(x.cmp(&y), Ordering::Equal);
  assert_eq!(x.cmp(&z), y.cmp(&z));

  let a = m("host1", 9001, MemberStatus::Joining);
  let b = joining(node("host1", 9001, -3), "default");
  assert_eq!(a.cmp(&b), Ordering::Greater, "the uid is signed");
  assert_eq!(b.cmp(&a), Ordering::Less, "the uid is signed");
  assert_eq!(a.partial_cmp(&b), Some(Ordering::Greater));
}

/// Lines 104-116.
#[test]
fn work_with_a_sorted_set() {
  for (kept, removed) in [
    (MemberStatus::Joining, MemberStatus::Up),
    (MemberStatus::Exiting, MemberStatus::Removed),
    (MemberStatus::Up, MemberStatus::Exiting),
  ] {
    let mut members = BTreeSet::from([m("host1", 9001, kept)]);
    assert!(members.remove(&m("host1", 9001, removed)));
    assert!(members.is_empty());
  }
  let mut members = BTreeSet::from([
    m("host1", 9002, MemberStatus::Up),
    m("host1", 9003, MemberStatus::Joining),
    m("host1", 9001, MemberStatus::Exiting),
  ]);
  assert!(members.remove(&m("host1", 9001, MemberStatus::Removed)));
  assert_eq!(members, BTreeSet::from([m("host1", 9002, MemberStatus::Up), m("host1", 9003, MemberStatus::Joining)]));
}

/// Lines 120-172: by port, by host name, and by both.
#[test]
fn order_addresses_by_host_name_and_port() {
  let mut nodes = [
    node("darkstar2", 1110, 7),
    node("darkstar0", 1111, 0),
    node("darkstar2", 1111, 0),
    node("darkstar0", 1110, 9),
    node("darkstar1", 1110, 0),
  ];
  nodes.sort_by(NodeKey::compare_address);
  let addresses = nodes.map(|node| (node.host, node.port));
  assert_eq!(
    addresses,
    [("darkstar0", 1110), ("darkstar0", 1111), ("darkstar1", 1110), ("darkstar2", 1110), ("darkstar2", 1111)]
  );
}
