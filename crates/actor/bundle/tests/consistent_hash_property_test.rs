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

// Property-based tests of the consistent-hashing node ring (#2306).
// Mirrors the routing of Pekko's `org.apache.pekko.routing.ConsistentHash`
// (v2.0.0 `routing/ConsistentHash.scala`): a key goes to the first virtual
// node clockwise from its hash, a ring position several nodes claim belongs
// to the lowest `toString`, and removing that owner hands the position back
// to the next claimant. A fixed-seed SplitMix64 draws node sets and add /
// remove sequences; every routing is compared with a model built from the
// definition above. Each property is also run against rings broken on
// purpose, and each broken ring must fail exactly the properties named for
// it. These are not ports of Pekko cases and are not counted in the ledger.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use fraktor_actor_kernel::kernel::routing::{ConsistentHash, MurmurHash};

const SEED: u64 = 0x2306_C0FF_EE15_A11D;
const CASES: usize = 160;
const KEYS: usize = 48;
// Pekko's ConsistentHashSpec pair: with a factor of 10 some of their virtual
// nodes land on the same ring position.
const COLLIDING: [&str; 2] = ["node-4230", "node-14323"];
const FACTORS: [u32; 4] = [1, 2, 3, 10];

struct SplitMix64 {
  state: u64,
}

impl SplitMix64 {
  fn next_u64(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  fn below(&mut self, bound: usize) -> usize {
    (self.next_u64() % bound as u64) as usize
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Property {
  BuildsLikeTheModel,
  RoutesLikeTheModel,
  IndependentOfInsertionOrder,
  MovesOnlyTheChangedNodesKeys,
}

#[derive(Clone, Debug)]
enum Op {
  Add(String),
  Remove(String),
}

trait Ring: Sized {
  fn build(nodes: &[String], factor: u32) -> Self;
  fn add(&self, node: &str) -> Self;
  fn remove(&self, node: &str) -> Self;
  fn node_for(&self, key: &str) -> Option<String>;
}

struct Real(ConsistentHash<String>);

impl Ring for Real {
  fn build(nodes: &[String], factor: u32) -> Self {
    Self(ConsistentHash::new(nodes.iter().cloned(), NonZeroU32::new(factor).unwrap()))
  }

  fn add(&self, node: &str) -> Self {
    Self(self.0.add(node.to_string()))
  }

  fn remove(&self, node: &str) -> Self {
    Self(self.0.remove(&node.to_string()))
  }

  fn node_for(&self, key: &str) -> Option<String> {
    self.0.node_for_str(key).cloned()
  }
}

fn virtual_nodes(node: &str, factor: u32) -> impl Iterator<Item = i32> {
  let node_hash = MurmurHash::string_hash(node);
  (1..=factor).map(move |vnode| MurmurHash::concatenate_node_hash(node_hash, vnode as i32))
}

/// The routing of the definition: the first position at or after the key's
/// hash, wrapping to the first position, owned by the lowest claimant name.
fn model_owner(members: &BTreeSet<String>, factor: u32, key: &str) -> Option<String> {
  let mut positions: BTreeMap<i32, &String> = BTreeMap::new();
  for node in members {
    for hash in virtual_nodes(node, factor) {
      positions.entry(hash).and_modify(|owner| *owner = (*owner).min(node)).or_insert(node);
    }
  }
  let hash = MurmurHash::string_hash(key);
  positions.range(hash..).next().or_else(|| positions.iter().next()).map(|(_, node)| (*node).clone())
}

struct Case {
  factor: u32,
  initial: Vec<String>,
  ops: Vec<Op>,
  keys: Vec<String>,
}

fn node_pool(rng: &mut SplitMix64) -> String {
  match rng.below(5) {
    | 0 => COLLIDING[rng.below(2)].to_string(),
    | _ => format!("node-{}", rng.below(6)),
  }
}

fn draw_case(rng: &mut SplitMix64) -> Case {
  let factor = FACTORS[rng.below(FACTORS.len())];
  let initial = (0..rng.below(4)).map(|_| node_pool(rng)).collect();
  let ops = (0..1 + rng.below(8))
    .map(|_| if rng.below(2) == 0 { Op::Add(node_pool(rng)) } else { Op::Remove(node_pool(rng)) })
    .collect();
  let keys = (0..KEYS).map(|index| format!("key-{}-{index}", rng.next_u64())).collect();
  Case { factor, initial, ops, keys }
}

fn routing<R: Ring>(ring: &R, keys: &[String]) -> Vec<Option<String>> {
  keys.iter().map(|key| ring.node_for(key)).collect()
}

fn model_routing(members: &BTreeSet<String>, factor: u32, keys: &[String]) -> Vec<Option<String>> {
  keys.iter().map(|key| model_owner(members, factor, key)).collect()
}

/// Rings built from the same members in different orders route alike.
fn check_order_independence<R: Ring>(case: &Case, members: &BTreeSet<String>) -> bool {
  let ascending: Vec<String> = members.iter().cloned().collect();
  let descending: Vec<String> = ascending.iter().rev().cloned().collect();
  let incremental = descending.iter().fold(R::build(&[], case.factor), |ring, node| ring.add(node));
  let reference = routing(&R::build(&ascending, case.factor), &case.keys);
  [R::build(&descending, case.factor), incremental].iter().all(|ring| routing(ring, &case.keys) == reference)
}

fn moved_only_changed_keys(op: &Op, before: &[Option<String>], after: &[Option<String>]) -> bool {
  before.iter().zip(after).all(|(old, new)| match op {
    | Op::Add(node) => old == new || new.as_deref() == Some(node.as_str()),
    | Op::Remove(node) => old == new || old.as_deref() == Some(node.as_str()),
  })
}

/// Runs one case and returns the properties it breaks.
fn violations<R: Ring>(case: &Case) -> BTreeSet<Property> {
  let mut broken = BTreeSet::new();
  let mut ring = R::build(&case.initial, case.factor);
  let mut members: BTreeSet<String> = case.initial.iter().cloned().collect();
  let mut before = routing(&ring, &case.keys);
  if before != model_routing(&members, case.factor, &case.keys) {
    broken.insert(Property::BuildsLikeTheModel);
  }
  for op in &case.ops {
    ring = match op {
      | Op::Add(node) => {
        members.insert(node.clone());
        ring.add(node)
      },
      | Op::Remove(node) => {
        members.remove(node);
        ring.remove(node)
      },
    };
    let after = routing(&ring, &case.keys);
    if after != model_routing(&members, case.factor, &case.keys) {
      broken.insert(Property::RoutesLikeTheModel);
    }
    if !moved_only_changed_keys(op, &before, &after) {
      broken.insert(Property::MovesOnlyTheChangedNodesKeys);
    }
    if !check_order_independence::<R>(case, &members) {
      broken.insert(Property::IndependentOfInsertionOrder);
    }
    before = after;
  }
  broken
}

fn broken_properties<R: Ring>() -> BTreeSet<Property> {
  let mut rng = SplitMix64 { state: SEED };
  (0..CASES).flat_map(|_| violations::<R>(&draw_case(&mut rng))).collect()
}

/// A ring kept as claimants per position, with switchable defects.
#[derive(Clone)]
struct BrokenRing<const DEFECT: u8> {
  factor: u32,
  positions: BTreeMap<i32, Vec<String>>,
  members: BTreeSet<String>,
}

const LAST_ADDED_WINS: u8 = 0;
const NO_WRAP_AROUND: u8 = 1;
const MODULO_PLACEMENT: u8 = 2;
const FORGETS_REMOVE: u8 = 3;
const BUILD_DROPS_THE_LAST_NODE: u8 = 4;

impl<const DEFECT: u8> Ring for BrokenRing<DEFECT> {
  fn build(nodes: &[String], factor: u32) -> Self {
    let empty = Self { factor, positions: BTreeMap::new(), members: BTreeSet::new() };
    let kept = if DEFECT == BUILD_DROPS_THE_LAST_NODE && nodes.len() > 1 { &nodes[..nodes.len() - 1] } else { nodes };
    kept.iter().fold(empty, |ring, node| ring.add(node))
  }

  fn add(&self, node: &str) -> Self {
    let mut next = self.clone();
    if next.members.insert(node.to_string()) {
      for hash in virtual_nodes(node, self.factor) {
        next.positions.entry(hash).or_default().push(node.to_string());
      }
    }
    next
  }

  fn remove(&self, node: &str) -> Self {
    let mut next = self.clone();
    if DEFECT == FORGETS_REMOVE {
      return next;
    }
    next.members.remove(node);
    for hash in virtual_nodes(node, self.factor) {
      if let Some(claimants) = next.positions.get_mut(&hash) {
        if DEFECT == LAST_ADDED_WINS {
          claimants.clear();
        }
        claimants.retain(|claimant| claimant != node);
      }
    }
    next.positions.retain(|_, claimants| !claimants.is_empty());
    next
  }

  fn node_for(&self, key: &str) -> Option<String> {
    let hash = MurmurHash::string_hash(key);
    if DEFECT == MODULO_PLACEMENT {
      let members: Vec<&String> = self.members.iter().collect();
      return (!members.is_empty()).then(|| members[hash.unsigned_abs() as usize % members.len()].clone());
    }
    let wrapped =
      if DEFECT == NO_WRAP_AROUND { self.positions.iter().next_back() } else { self.positions.iter().next() };
    let (_, claimants) = self.positions.range(hash..).next().or(wrapped)?;
    let owner = if DEFECT == LAST_ADDED_WINS { claimants.last() } else { claimants.iter().min() };
    owner.cloned()
  }
}

#[test]
fn pekkos_colliding_pair_still_collides_with_this_hash() {
  let left: BTreeSet<i32> = virtual_nodes(COLLIDING[0], 10).collect();
  assert!(virtual_nodes(COLLIDING[1], 10).any(|hash| left.contains(&hash)), "the generator relies on this collision");
}

#[test]
fn the_generator_reaches_collisions_wrap_around_and_no_op_updates() {
  let mut rng = SplitMix64 { state: SEED };
  let (mut collisions, mut wraps, mut absent_removes) = (0, 0, 0);
  for _ in 0..CASES {
    let case = draw_case(&mut rng);
    let mut members: BTreeSet<String> = case.initial.iter().cloned().collect();
    for op in &case.ops {
      match op {
        | Op::Add(node) => {
          members.insert(node.clone());
        },
        | Op::Remove(node) => absent_removes += usize::from(!members.remove(node)),
      }
      collisions += usize::from(case.factor == 10 && COLLIDING.iter().all(|node| members.contains(*node)));
      let max = members.iter().flat_map(|node| virtual_nodes(node, case.factor)).max();
      wraps += case.keys.iter().filter(|key| max.is_some_and(|max| MurmurHash::string_hash(key) > max)).count();
    }
  }
  assert!(collisions > 0 && wraps > 0 && absent_removes > 0, "{collisions} {wraps} {absent_removes}");
}

#[test]
fn the_real_ring_keeps_every_property() {
  let mut rng = SplitMix64 { state: SEED };
  for index in 0..CASES {
    assert_eq!(violations::<Real>(&draw_case(&mut rng)), BTreeSet::new(), "case {index}");
  }
}

#[test]
fn every_ring_keeps_the_virtual_nodes_factor_it_was_built_with() {
  let mut rng = SplitMix64 { state: SEED };
  for _ in 0..CASES {
    let case = draw_case(&mut rng);
    let factor = NonZeroU32::new(case.factor).unwrap();
    let mut ring = Real::build(&case.initial, case.factor);
    assert_eq!(ring.0.virtual_nodes_factor(), factor);
    for op in &case.ops {
      ring = match op {
        | Op::Add(node) => ring.add(node),
        | Op::Remove(node) => ring.remove(node),
      };
      assert_eq!(ring.0.virtual_nodes_factor(), factor, "after {op:?}");
    }
  }
}

#[test]
fn the_reference_ring_without_a_defect_keeps_every_property() {
  const NO_DEFECT: u8 = u8::MAX;
  assert_eq!(broken_properties::<BrokenRing<NO_DEFECT>>(), BTreeSet::new());
}

// Pekko 1.x behaved this way: the last node added owned a shared position, and
// removing a node dropped the position even when another node still claimed it.
#[test]
fn a_ring_where_the_last_added_claimant_wins_is_caught() {
  let expected = BTreeSet::from([
    Property::RoutesLikeTheModel,
    Property::IndependentOfInsertionOrder,
    Property::MovesOnlyTheChangedNodesKeys,
  ]);
  assert_eq!(broken_properties::<BrokenRing<LAST_ADDED_WINS>>(), expected);
}

#[test]
fn a_ring_without_wrap_around_is_caught() {
  let expected = BTreeSet::from([Property::BuildsLikeTheModel, Property::RoutesLikeTheModel]);
  assert_eq!(broken_properties::<BrokenRing<NO_WRAP_AROUND>>(), expected);
}

#[test]
fn modulo_placement_is_caught_as_not_consistent() {
  let expected = BTreeSet::from([
    Property::BuildsLikeTheModel,
    Property::RoutesLikeTheModel,
    Property::MovesOnlyTheChangedNodesKeys,
  ]);
  assert_eq!(broken_properties::<BrokenRing<MODULO_PLACEMENT>>(), expected);
}

#[test]
fn a_ring_that_forgets_removals_is_caught() {
  assert_eq!(broken_properties::<BrokenRing<FORGETS_REMOVE>>(), BTreeSet::from([Property::RoutesLikeTheModel]));
}

#[test]
fn a_ring_whose_constructor_drops_a_node_is_caught() {
  let expected =
    BTreeSet::from([Property::BuildsLikeTheModel, Property::RoutesLikeTheModel, Property::IndependentOfInsertionOrder]);
  assert_eq!(broken_properties::<BrokenRing<BUILD_DROPS_THE_LAST_NODE>>(), expected);
}

// No drawn key hashes exactly onto a ring position, so this fixed key covers
// that branch: the owner of the position itself, not the next one clockwise.
#[test]
fn a_key_on_a_ring_position_goes_to_that_positions_owner() {
  let key = "\u{929d}\u{320f}";
  assert!(
    virtual_nodes("node-2", 1).any(|hash| hash == MurmurHash::string_hash(key)),
    "the key sits on node-2's position"
  );
  let ring = Real::build(&["node-1".to_string(), "node-2".to_string()], 1);
  assert_eq!(ring.node_for(key).as_deref(), Some("node-2"));
}
