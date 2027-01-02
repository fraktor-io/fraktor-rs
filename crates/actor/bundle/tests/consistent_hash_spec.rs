// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko's `org.apache.pekko.routing.ConsistentHashSpec`
//! (`actor-tests/src/test/scala/org/apache/pekko/routing/ConsistentHashSpec.scala`, v2.0.0).

use std::num::NonZeroU32;

use fraktor_actor_kernel::kernel::routing::ConsistentHash;

// With a factor of 10 the virtual nodes of these two share ring positions.
const NODE_A: &str = "node-4230";
const NODE_B: &str = "node-14323";
const NODE_C: &str = "node-1";
const FACTOR: NonZeroU32 = NonZeroU32::new(10).unwrap();
const KEYS: usize = 10_000;

type Ring = ConsistentHash<String>;

fn ring<'a>(nodes: impl IntoIterator<Item = &'a str>) -> Ring {
  ConsistentHash::new(nodes.into_iter().map(String::from), FACTOR)
}

fn add(ring: &Ring, node: &str) -> Ring {
  ring.add(node.to_owned())
}

fn remove(ring: &Ring, node: &str) -> Ring {
  ring.remove(&node.to_owned())
}

/// The first key that the two rings send to different nodes, with both nodes.
fn first_difference(left: &Ring, right: &Ring) -> Option<(String, Option<String>, Option<String>)> {
  (0..KEYS).map(|index| format!("key-{index}")).find_map(|key| {
    let (from_left, from_right) = (left.node_for_str(&key), right.node_for_str(&key));
    assert!(from_left.is_some() && from_right.is_some(), "{key} has no node");
    (from_left != from_right).then(|| (key.clone(), from_left.cloned(), from_right.cloned()))
  })
}

#[track_caller]
fn assert_same_routing(left: &Ring, right: &Ring) {
  assert_eq!(first_difference(left, right), None);
}

// ConsistentHash must "route keys independently of the order the nodes were given"
#[test]
fn route_keys_independently_of_the_order_the_nodes_were_given() {
  assert_same_routing(&ring([NODE_A, NODE_B, NODE_C]), &ring([NODE_B, NODE_A, NODE_C]));
  assert_same_routing(&ring([NODE_A, NODE_B, NODE_C]), &ring([NODE_C, NODE_B, NODE_A]));
}

// ConsistentHash must "route keys independently of the order the nodes were added"
#[test]
fn route_keys_independently_of_the_order_the_nodes_were_added() {
  let expected = ring([NODE_A, NODE_B, NODE_C]);
  assert_same_routing(&add(&add(&ring([NODE_C]), NODE_A), NODE_B), &expected);
  assert_same_routing(&add(&add(&ring([NODE_C]), NODE_B), NODE_A), &expected);
}

// ConsistentHash must "restore the colliding virtual nodes of the remaining node when a node is removed"
#[test]
fn restore_the_colliding_virtual_nodes_of_the_remaining_node_when_a_node_is_removed() {
  for given in [[NODE_A, NODE_B, NODE_C], [NODE_B, NODE_A, NODE_C]] {
    assert_same_routing(&remove(&ring(given), NODE_A), &ring([NODE_B, NODE_C]));
    assert_same_routing(&remove(&ring(given), NODE_B), &ring([NODE_A, NODE_C]));
  }
}

// ConsistentHash must "not remove virtual nodes of other nodes when removing a node that is not in the ring"
#[test]
fn not_remove_virtual_nodes_of_other_nodes_when_removing_a_node_that_is_not_in_the_ring() {
  let without_a = ring([NODE_B, NODE_C]);
  assert_same_routing(&remove(&without_a, NODE_A), &without_a);
}

// ConsistentHash must "build the same ring with apply as by adding the nodes one by one"
#[test]
fn build_the_same_ring_at_once_as_by_adding_the_nodes_one_by_one() {
  let mut many: Vec<String> = (0..200).map(|index| format!("node-host-{index}")).collect();
  many.extend([NODE_A, NODE_B, NODE_C, NODE_A].map(String::from));
  let incremental = many.iter().fold(ring([]), |ring, node| add(&ring, node));

  assert_same_routing(&ring(many.iter().map(String::as_str)), &incremental);
  assert_same_routing(&ring(many.iter().rev().map(String::as_str)), &incremental);
}

// ConsistentHash must "be empty after all nodes are removed"
#[test]
fn be_empty_after_all_nodes_are_removed() {
  let both = ring([NODE_A, NODE_B]);
  assert!(!both.is_empty());
  assert!(remove(&remove(&both, NODE_A), NODE_B).is_empty());
}

// ConsistentHash must "not change the ring when a node is added again"
#[test]
fn not_change_the_ring_when_a_node_is_added_again() {
  let ring = ring([NODE_A, NODE_B, NODE_C]);
  assert_same_routing(&add(&ring, NODE_A), &ring);
  assert_same_routing(&add(&ring, NODE_B), &ring);
}
