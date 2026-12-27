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

//! Ported from Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/routing/RoutingLogicSpec.scala`
//! (#2626).
//!
//! Pekko's `Set(refA, refB, …)` is a `Vec` here; the logics take it as a set.
//! Pekko's `verifyConsistentHashing` returns a `Boolean` that the test body
//! discards; the port asserts it.

use std::{
  any::Any,
  collections::BTreeMap,
  panic::{self, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  internal::routing::{ConsistentHashingLogic, RandomLogic, RoundRobinLogic, RoutingLogic},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const EMPTY_MESSAGE: () = ();

fn refs<const N: usize>(kit: &ActorTestKit, names: [&str; N]) -> [ActorRef<()>; N] {
  names.map(|name| kit.create_test_probe_named::<()>(name).actor_ref().clone())
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
  payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|message| (*message).to_owned()))
    .expect("a panic with a message")
}

// "The round robin routing logic" must "round robin" (RoutingLogicSpec.scala:32-45).
#[test]
fn the_round_robin_routing_logic_must_round_robin() {
  let kit = ActorTestKit::new("RoutingLogicSpecRoundRobin");
  let [ref_a, ref_b, ref_c] = refs(&kit, ["a", "b", "c"]);
  let all_routees = vec![ref_a.clone(), ref_b.clone(), ref_c.clone()];

  let mut logic = RoundRobinLogic::new();

  logic.routees_updated(all_routees);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_a);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_b);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_c);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_a);
}

// "The round robin routing logic" must "not skip one on removal"
// (RoutingLogicSpec.scala:47-61).
#[test]
fn the_round_robin_routing_logic_must_not_skip_one_on_removal() {
  let kit = ActorTestKit::new("RoutingLogicSpecNotSkip");
  let [ref_a, ref_b, ref_c] = refs(&kit, ["a", "b", "c"]);
  let all_routees = vec![ref_a.clone(), ref_b.clone(), ref_c.clone()];

  let mut logic = RoundRobinLogic::new();
  logic.routees_updated(all_routees);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_a);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_b);

  let b_removed = vec![ref_a, ref_c.clone()];
  logic.routees_updated(b_removed);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_c);
}

// "The round robin routing logic" must "handle last one removed"
// (RoutingLogicSpec.scala:63-75).
#[test]
fn the_round_robin_routing_logic_must_handle_last_one_removed() {
  let kit = ActorTestKit::new("RoutingLogicSpecLastRemoved");
  let [ref_a, ref_b] = refs(&kit, ["a", "b"]);
  let all_routees = vec![ref_a.clone(), ref_b];

  let mut logic = RoundRobinLogic::new();
  logic.routees_updated(all_routees);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_a);

  let b_removed = vec![ref_a.clone()];
  logic.routees_updated(b_removed);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_a);
}

// "The round robin routing logic" must "move on to next when several removed"
// (RoutingLogicSpec.scala:77-93).
#[test]
fn the_round_robin_routing_logic_must_move_on_to_next_when_several_removed() {
  // this can happen with a group router update
  let kit = ActorTestKit::new("RoutingLogicSpecSeveralRemoved");
  let [ref_a, ref_b, ref_c, ref_d] = refs(&kit, ["a", "b", "c", "d"]);
  let all_routees = vec![ref_a.clone(), ref_b.clone(), ref_c.clone(), ref_d];

  let mut logic = RoundRobinLogic::new();
  logic.routees_updated(all_routees);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_a);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_b);

  let several_removed = vec![ref_a, ref_c.clone()];
  logic.routees_updated(several_removed);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_c);
}

// "The round robin routing logic" must "wrap around when several removed"
// (RoutingLogicSpec.scala:95-112).
#[test]
fn the_round_robin_routing_logic_must_wrap_around_when_several_removed() {
  // this can happen with a group router update
  let kit = ActorTestKit::new("RoutingLogicSpecWrapAround");
  let [ref_a, ref_b, ref_c, ref_d] = refs(&kit, ["a", "b", "c", "d"]);
  let all_routees = vec![ref_a.clone(), ref_b.clone(), ref_c.clone(), ref_d];

  let mut logic = RoundRobinLogic::new();
  logic.routees_updated(all_routees);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_a);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_b);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_c);

  let several_removed = vec![ref_a.clone(), ref_c];
  logic.routees_updated(several_removed);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_a);
}

// "The round robin routing logic" must "pick first in with a completely new
// set of routees" (RoutingLogicSpec.scala:114-131).
#[test]
fn the_round_robin_routing_logic_must_pick_first_in_with_a_completely_new_set_of_routees() {
  // this can happen with a group router update
  let kit = ActorTestKit::new("RoutingLogicSpecNewSet");
  let [ref_a, ref_b, ref_c, ref_d] = refs(&kit, ["a", "b", "c", "d"]);
  let initial_routees = vec![ref_a.clone(), ref_b.clone()];

  let mut logic = RoundRobinLogic::new();
  logic.routees_updated(initial_routees);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_a);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_b);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_a);

  let several_removed = vec![ref_c.clone(), ref_d];
  logic.routees_updated(several_removed);
  assert_eq!(logic.select_routee(&EMPTY_MESSAGE), ref_c);
}

// "The random logic" must "select randomly" (RoutingLogicSpec.scala:135-152).
#[test]
fn the_random_logic_must_select_randomly() {
  let kit = ActorTestKit::new("RoutingLogicSpecRandom");
  let routees = refs(&kit, ["a", "b", "c", "d"]).to_vec();

  let mut logic = RandomLogic::new();
  logic.routees_updated(routees.clone());

  for _ in 0..=10 {
    // not much to verify here, but let's exercise it at least
    let routee = logic.select_routee(&EMPTY_MESSAGE);
    assert!(routees.contains(&routee), "{routee:?} is not among {routees:?}");
  }
}

fn self_address(kit: &ActorTestKit) -> Address {
  kit.system().address().clone()
}

fn modulo10_mapping() -> Arc<dyn Fn(&i32) -> String + Send + Sync> {
  Arc::new(|input: &i32| (input % 10).to_string())
}

/// `(1 to 1000).groupBy(modulo10Mapping)`.
fn messages() -> BTreeMap<String, Vec<i32>> {
  let mapping = modulo10_mapping();
  let mut groups: BTreeMap<String, Vec<i32>> = BTreeMap::new();
  for message in 1..=1000 {
    groups.entry(mapping(&message)).or_default().push(message);
  }
  groups
}

fn int_refs<const N: usize>(kit: &ActorTestKit, names: [&str; N]) -> [ActorRef<i32>; N] {
  names.map(|name| kit.create_test_probe_named::<i32>(name).actor_ref().clone())
}

/// `verifyConsistentHashing`: every group of messages reaches one routee.
fn verify_consistent_hashing(logic: &mut ConsistentHashingLogic<i32>) -> bool {
  messages().values().all(|group| {
    let refs: Vec<ActorRef<i32>> = group.iter().map(|message| logic.select_routee(message)).collect();
    refs.first().is_none_or(|head| refs.iter().all(|other| other == head))
  })
}

/// `consitentHashingTestWithVirtualizationFactor`.
fn consistent_hashing_test_with_virtualization_factor(kit: &ActorTestKit, virtualization_factor: u32) -> bool {
  let mut logic = ConsistentHashingLogic::new(virtualization_factor, modulo10_mapping(), self_address(kit));
  let [ref_a, ref_b, ref_c, ref_d] = int_refs(kit, ["a", "b", "c", "d"]);
  logic.routees_updated(vec![ref_a, ref_b, ref_c, ref_d]);
  verify_consistent_hashing(&mut logic)
}

// "The consistent hashing logic" must "not accept virtualization factor
// lesser than 1" (RoutingLogicSpec.scala:163-168).
#[test]
fn the_consistent_hashing_logic_must_not_accept_virtualization_factor_lesser_than_1() {
  let kit = ActorTestKit::new("RoutingLogicSpecFactor");
  let address = self_address(&kit);
  let caught = panic::catch_unwind(AssertUnwindSafe(|| {
    drop(ConsistentHashingLogic::new(0, modulo10_mapping(), address));
  }))
  .expect_err("a factor of 0 is refused");
  assert_eq!(panic_message(caught), "requirement failed: virtualNodesFactor has to be a positive integer");
}

// "The consistent hashing logic" must "throw an error when there are no
// routees" (RoutingLogicSpec.scala:170-178).
#[test]
fn the_consistent_hashing_logic_must_throw_an_error_when_there_are_no_routees() {
  let kit = ActorTestKit::new("RoutingLogicSpecNoRoutees");
  let mut logic = ConsistentHashingLogic::new(1, modulo10_mapping(), self_address(&kit));
  let caught =
    panic::catch_unwind(AssertUnwindSafe(|| logic.select_routee(&0))).expect_err("an empty ring has no node for a key");
  let message = panic_message(caught);
  let pattern = regex_lite::Regex::new(r"^Can't get node for \[.+\] from an empty node ring$").expect("valid regex");
  assert!(pattern.is_match(&message), "unexpected message: {message}");
}

// "The consistent hashing logic" must "hash consistently" (RoutingLogicSpec.scala:180-182).
#[test]
fn the_consistent_hashing_logic_must_hash_consistently() {
  let kit = ActorTestKit::new("RoutingLogicSpecHash");
  assert!(consistent_hashing_test_with_virtualization_factor(&kit, 1));
}

// "The consistent hashing logic" must "hash consistently with virtualization
// factor" (RoutingLogicSpec.scala:184-186).
#[test]
fn the_consistent_hashing_logic_must_hash_consistently_with_virtualization_factor() {
  let kit = ActorTestKit::new("RoutingLogicSpecHashFactor");
  assert!(consistent_hashing_test_with_virtualization_factor(&kit, 13));
}

// "The consistent hashing logic" must "hash consistently when several new
// added" (RoutingLogicSpec.scala:188-200).
#[test]
fn the_consistent_hashing_logic_must_hash_consistently_when_several_new_added() {
  let kit = ActorTestKit::new("RoutingLogicSpecHashAdded");
  let mut logic = ConsistentHashingLogic::new(2, modulo10_mapping(), self_address(&kit));
  let [ref_a, ref_b, ref_c, ref_d] = int_refs(&kit, ["a", "b", "c", "d"]);
  logic.routees_updated(vec![ref_a.clone(), ref_b.clone(), ref_c, ref_d]);
  // every group should have the same actor ref
  assert!(verify_consistent_hashing(&mut logic));
  logic.routees_updated(vec![ref_a, ref_b]);
  assert!(verify_consistent_hashing(&mut logic));
}

// "The consistent hashing logic" must "hash consistently when several new
// removed" (RoutingLogicSpec.scala:202-214).
#[test]
fn the_consistent_hashing_logic_must_hash_consistently_when_several_new_removed() {
  let kit = ActorTestKit::new("RoutingLogicSpecHashRemoved");
  let mut logic = ConsistentHashingLogic::new(2, modulo10_mapping(), self_address(&kit));
  let [ref_a, ref_b, ref_c, ref_d] = int_refs(&kit, ["a", "b", "c", "d"]);
  logic.routees_updated(vec![ref_a.clone(), ref_b.clone()]);
  // every group should have the same actor ref
  assert!(verify_consistent_hashing(&mut logic));
  logic.routees_updated(vec![ref_a, ref_b, ref_c, ref_d]);
  assert!(verify_consistent_hashing(&mut logic));
}

// Not a case of `RoutingLogicSpec`. A new set of routees gives the ring that a
// logic has which saw no other set, as Pekko's chain of `:-` and `:+` does
// (RoutingLogic.scala:103-117).
#[test]
fn the_consistent_hashing_logic_must_select_as_a_new_one_after_each_change_of_the_routees() {
  let kit = ActorTestKit::new("RoutingLogicSpecHashChanges");
  let refs = int_refs(&kit, ["a", "b", "c", "d"]);
  let mut changed = ConsistentHashingLogic::new(3, modulo10_mapping(), self_address(&kit));
  let sets: [&[usize]; 9] =
    [&[0], &[0, 1, 2, 3], &[3, 2, 1, 0], &[1, 2], &[0, 3], &[0, 3, 3], &[2, 3], &[], &[1, 0, 2]];
  for set in sets {
    let routees: Vec<ActorRef<i32>> = set.iter().map(|&index| refs[index].clone()).collect();
    changed.routees_updated(routees.clone());
    if routees.is_empty() {
      panic::catch_unwind(AssertUnwindSafe(|| changed.select_routee(&0))).expect_err("an empty ring has no node");
      continue;
    }
    let mut fresh = ConsistentHashingLogic::new(3, modulo10_mapping(), self_address(&kit));
    fresh.routees_updated(routees);
    for message in 0..10 {
      assert_eq!(changed.select_routee(&message), fresh.select_routee(&message), "message {message} to {set:?}");
    }
  }
}
