// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A query that timed out must not answer a later one (#950).

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Arc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_persistence_testkit::{
  dilated, fault::WakeGate, kit::DurableStateTestKitPlugin, memory::InMemoryDurableStateStore,
  state_kit::DurableStateBehaviorTestKit,
};
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};
use fraktor_testkit_typed::{
  actor_test_kit::{ActorTestKit, TestKitCommand},
  TestKitSettings,
};

type Kit<'a> = DurableStateBehaviorTestKit<'a, i32, i32, TestKitCommand>;

fn actors(store: &InMemoryDurableStateStore) -> ActorTestKit {
  let settings = TestKitSettings::new().with_single_expect_default_timeout(dilated(Duration::from_millis(500)));
  let setup = ActorSystemSetup::empty().with_setup(DurableStateTestKitPlugin::persistence_setup(store));
  ActorTestKit::with_setup_and_settings("LateStateReplySpec", setup, settings)
}

/// A test kit whose command `1` timed out, and whose actor answered that query afterwards.
fn kit_with_a_late_reply<'a>(actors: &'a ActorTestKit, store: &Arc<InMemoryDurableStateStore>) -> Kit<'a> {
  let counter = DurableStateBehavior::new("counter", 0, |total, amount: &i32| Effect::persist(total + amount));
  let mut kit = Kit::new(actors, store.clone(), counter.into_behavior());
  let gate = WakeGate::new();
  store.arm_gate(gate.clone());
  assert!(catch_unwind(AssertUnwindSafe(|| kit.run_command(1))).is_err(), "the query waits for the write");
  assert!(gate.is_parked(), "the write is open");
  gate.release();
  // Nothing tells that the late reply was sent, so the actor gets time to send it.
  actors.create_test_probe::<()>().expect_no_message_within(dilated(Duration::from_millis(100)));
  assert_eq!(store.stored_revision("counter"), 1, "the write has ended");
  kit
}

#[test]
fn a_late_reply_does_not_reach_the_queries_after_a_clear() {
  let store = Arc::new(InMemoryDurableStateStore::new());
  let actors = actors(&store);
  let mut kit = kit_with_a_late_reply(&actors, &store);
  kit.clear();
  assert_eq!(kit.run_command(10).state(), &10);
  assert_eq!(kit.run_command(10).state(), &20);
  assert_eq!(kit.state(), 20);
}

#[test]
fn a_late_reply_does_not_reach_the_queries_after_a_restart() {
  let store = Arc::new(InMemoryDurableStateStore::new());
  let actors = actors(&store);
  let mut kit = kit_with_a_late_reply(&actors, &store);
  assert_eq!(kit.restart().state(), &1);
  assert_eq!(kit.run_command(10).state(), &11);
  assert_eq!(kit.run_command(10).state(), &21);
  assert_eq!(kit.state(), 21);
}

#[test]
fn a_late_reply_does_not_reach_the_next_command_of_the_same_actor() {
  let store = Arc::new(InMemoryDurableStateStore::new());
  let actors = actors(&store);
  let mut kit = kit_with_a_late_reply(&actors, &store);
  assert_eq!(kit.run_command(10).state(), &11);
  assert_eq!(kit.run_command(10).state(), &21);
  assert_eq!(kit.state(), 21);
}
