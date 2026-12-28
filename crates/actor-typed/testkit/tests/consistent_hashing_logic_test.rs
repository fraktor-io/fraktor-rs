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

//! What a consistent hashing logic selects after its routees change (#3167).
//!
//! A new set of routees gives the ring that a logic has which saw no other
//! set, as Pekko's chain of `:-` and `:+` does (RoutingLogic.scala:103-117).
//! `RoutingLogicSpec` has no such case.

use std::{
  num::NonZeroU32,
  panic::{self, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  internal::routing::{ConsistentHashingLogic, RoutingLogic},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn new_logic(kit: &ActorTestKit) -> ConsistentHashingLogic<i32> {
  let modulo10 = Arc::new(|input: &i32| (input % 10).to_string());
  ConsistentHashingLogic::new(NonZeroU32::new(3).unwrap(), modulo10, kit.system().address().clone())
}

#[test]
fn the_consistent_hashing_logic_must_select_as_a_new_one_after_each_change_of_the_routees() {
  let kit = ActorTestKit::new("ConsistentHashingLogicChanges");
  let refs = ["a", "b", "c", "d"].map(|name| kit.create_test_probe_named::<i32>(name).actor_ref().clone());
  let mut changed = new_logic(&kit);
  let sets: [&[usize]; 9] =
    [&[0], &[0, 1, 2, 3], &[3, 2, 1, 0], &[1, 2], &[0, 3], &[0, 3, 3], &[2, 3], &[], &[1, 0, 2]];
  for set in sets {
    let routees: Vec<ActorRef<i32>> = set.iter().map(|&index| refs[index].clone()).collect();
    changed.routees_updated(routees.clone());
    if routees.is_empty() {
      panic::catch_unwind(AssertUnwindSafe(|| changed.select_routee(&0))).expect_err("an empty ring has no node");
      continue;
    }
    let mut fresh = new_logic(&kit);
    fresh.routees_updated(routees);
    for message in 0..10 {
      assert_eq!(changed.select_routee(&message), fresh.select_routee(&message), "message {message} to {set:?}");
    }
  }
}
