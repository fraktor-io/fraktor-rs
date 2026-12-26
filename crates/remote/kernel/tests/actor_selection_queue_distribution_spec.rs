// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `ActorSelectionQueueDistributionSpec.scala` (Pekko v2.0.0, 15 cases).

extern crate fraktor_remote_testkit;

use std::collections::BTreeSet;

use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  queue_distribution::{ActorSelectionQueueDistributor as Dist, SelectionEnvelope, SelectionPathElement as Elem},
};

const ORDINARY: usize = Dist::ORDINARY_QUEUE_INDEX;

fn elems(names: &[&str]) -> Vec<Elem> {
  names.iter().map(|n| Elem::ChildName((*n).to_owned())).collect()
}

fn env(names: &[&str]) -> SelectionEnvelope {
  SelectionEnvelope::from_elements(elems(names))
}

fn env_with_unknown_fields(names: &[&str]) -> Vec<u8> {
  let mut w = ProtoWriter::new();
  w.bytes::<1>(&[]);
  w.varint::<2>(0);
  w.varint::<42>(17);
  for n in names {
    let mut s = ProtoWriter::new();
    s.varint::<1>(1);
    s.bytes::<2>(n.as_bytes());
    s.varint::<43>(17);
    w.bytes::<3>(&s.finish());
  }
  w.finish()
}

fn inbound_lane(names: &[&str], lanes: usize, uid: i64) -> usize {
  Dist::inbound_lane(Dist::path_hash_from_envelope(&env(names)), uid, lanes)
}

#[test]
fn distribute_different_outbound_target_paths_across_lanes() {
  let distinct: BTreeSet<usize> =
    (1..=100).map(|i| Dist::outbound_queue_index(&elems(&["user", &format!("echo{i}")]), 3)).collect();
  assert!(distinct.len() > 1);
  assert!(distinct.iter().all(|&idx| (ORDINARY..ORDINARY + 3).contains(&idx)));
}

#[test]
fn produce_non_negative_queue_indices_even_for_negative_hash_codes() {
  for i in 1..=1000 {
    assert!(Dist::outbound_queue_index(&elems(&["user", &format!("actor{i}")]), 3) >= ORDINARY);
  }
}

#[test]
fn preserve_ordering_for_same_target_path() {
  let path = elems(&["user", "echoA"]);
  let distinct: BTreeSet<usize> = (1..=10).map(|_| Dist::outbound_queue_index(&path, 3)).collect();
  assert_eq!(distinct.len(), 1);
}

#[test]
fn use_single_lane_when_outbound_lanes_is_1() {
  let distinct: Vec<usize> = (1..=10)
    .map(|i| Dist::outbound_queue_index(&elems(&["user", &format!("echo{i}")]), 1))
    .collect::<BTreeSet<_>>()
    .into_iter()
    .collect();
  assert_eq!(distinct, vec![ORDINARY]);
}

#[test]
fn not_concentrate_all_paths_on_lane_0() {
  let offsets: Vec<usize> = ["echoA2", "echoB2", "echoC2"]
    .iter()
    .map(|n| Dist::outbound_queue_index(&elems(&["user", n]), 3) - ORDINARY)
    .collect();
  assert_ne!(offsets, vec![0, 0, 0]);
}

#[test]
fn distribute_inbound_actor_selection_messages_by_selected_target_path() {
  let distinct: BTreeSet<usize> = (1..=100).map(|i| inbound_lane(&["user", &format!("echo{i}")], 3, 17)).collect();
  assert!(distinct.len() > 1);
}

#[test]
fn not_concentrate_inbound_actor_selection_messages_on_root_guardian_lane() {
  let lanes: Vec<usize> = ["echoA2", "echoB2", "echoC2"].iter().map(|n| inbound_lane(&["user", n], 3, 17)).collect();
  assert_ne!(lanes, vec![Dist::inbound_lane(0, 17, 3); 3]);
}

#[test]
fn preserve_inbound_ordering_for_same_selected_target_path_and_origin() {
  let distinct: BTreeSet<usize> = (1..=10).map(|_| inbound_lane(&["user", "echoA2"], 3, 17)).collect();
  assert_eq!(distinct.len(), 1);
}

#[test]
fn parse_actor_selection_path_hash_without_moving_envelope_buffer_position() {
  let e = env(&["user", "echoA2"]);
  let mut buf = 17_i32.to_be_bytes().to_vec();
  buf.extend_from_slice(&e.encode_protobuf());
  let pos = 4_usize;
  assert_eq!(Dist::path_hash_from_bytes(&buf[pos..]), Some(Dist::path_hash_from_envelope(&e)));
  assert_eq!(pos, 4);
}

#[test]
fn skip_unknown_fields_when_parsing_actor_selection_path_hash() {
  let e = env(&["user", "echoA2"]);
  assert_eq!(
    Dist::path_hash_from_bytes(&env_with_unknown_fields(&["user", "echoA2"])),
    Some(Dist::path_hash_from_envelope(&e))
  );
}

#[test]
fn ignore_invalid_actor_selection_envelopes_when_computing_path_hash() {
  assert_eq!(Dist::path_hash_from_bytes(&[1, 2, 3]), None);
}

#[test]
fn produce_consistent_hash_for_select_parent_elements() {
  let e = SelectionEnvelope::from_elements(vec![
    Elem::ChildName("user".into()),
    Elem::Parent,
    Elem::ChildName("echo".into()),
  ]);
  assert_eq!(Dist::path_hash_from_bytes(&e.encode_protobuf()), Some(Dist::path_hash_from_envelope(&e)));
}

#[test]
fn produce_consistent_hash_for_select_child_pattern_elements() {
  let e = SelectionEnvelope::from_elements(vec![Elem::ChildName("user".into()), Elem::ChildPattern("echo*".into())]);
  assert_eq!(Dist::path_hash_from_bytes(&e.encode_protobuf()), Some(Dist::path_hash_from_envelope(&e)));
}

#[test]
fn produce_distinct_hashes_for_different_selection_path_element_types() {
  let h_name = Dist::path_hash_from_envelope(&env(&["user", "echo"]));
  let h_parent = Dist::path_hash_from_envelope(&SelectionEnvelope::from_elements(vec![
    Elem::ChildName("user".into()),
    Elem::Parent,
    Elem::ChildName("echo".into()),
  ]));
  let h_pattern = Dist::path_hash_from_envelope(&SelectionEnvelope::from_elements(vec![
    Elem::ChildName("user".into()),
    Elem::ChildPattern("echo*".into()),
  ]));
  assert_ne!(h_name, h_parent);
  assert_ne!(h_name, h_pattern);
  assert_ne!(h_parent, h_pattern);
}

#[test]
fn distribute_paths_with_select_parent_across_inbound_lanes() {
  let distinct: BTreeSet<usize> = ["echoA", "echoB", "echoC"]
    .iter()
    .map(|n| {
      let e = SelectionEnvelope::from_elements(vec![
        Elem::ChildName("user".into()),
        Elem::Parent,
        Elem::ChildName((*n).into()),
      ]);
      Dist::inbound_lane(Dist::path_hash_from_envelope(&e), 42, 3)
    })
    .collect();
  assert!(distinct.len() > 1);
}
