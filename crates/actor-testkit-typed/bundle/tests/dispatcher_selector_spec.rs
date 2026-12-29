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

//! Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
//! actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/DispatcherSelectorSpec.scala.
//!
//! The original's `ping-pong-dispatcher` is a `PinnedDispatcher` of the test
//! kit's config. The port registers it as a pinned dispatcher of the test
//! kit's `Dispatchers`, on the executors of the standard boundary, whose
//! threads are named `<system name>-<dispatcher id>-<n>` as on the JVM.
//! The port has no `SpawnProtocol` yet, so the cases that spawn through it use
//! the test-local [`Spawn`](crate::support::Spawn), which spawns as
//! `SpawnProtocol.Spawn` does.

use std::sync::Arc;

use crate::support::{dispatchers, executors, setup, thread_name, Spawn};
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  props::{DispatcherSelector, Props},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe};

const SYSTEM_NAME: &str = "DispatcherSelectorSpec";
const PING_PONG_DISPATCHER: &str = "ping-pong-dispatcher";

/// `PingPong.Ping`.
#[derive(Debug)]
struct Ping(ActorRef<Pong>);

/// `PingPong.Pong`, carrying the name of the thread that answered.
#[derive(Debug)]
struct Pong(String);

/// `PingPong()`: answers each ping with the name of its thread.
fn ping_pong() -> Behavior<Ping> {
  Behaviors::receive_message(|Ping(reply_to)| {
    reply_to.tell(Pong(thread_name()));
    Behaviors::same()
  })
}

/// The test kit whose config defines the pinned `ping-pong-dispatcher`.
fn spec_test_kit() -> ActorTestKit {
  ActorTestKit::with_setup(SYSTEM_NAME, setup(dispatchers().with_pinned(PING_PONG_DISPATCHER, executors())))
}

/// Pings `pinged` and returns the name of the thread that answered.
fn thread_of(kit: &ActorTestKit, pinged: &ActorRef<Ping>) -> String {
  let probe = kit.create_test_probe::<Pong>();
  pinged.tell(Ping(probe.actor_ref().clone()));
  probe.receive_message().0
}

fn assert_on_ping_pong_dispatcher(thread: &str) {
  assert!(thread.starts_with("DispatcherSelectorSpec-ping-pong-dispatcher"), "unexpected thread: {thread}");
}

// "DispatcherSelector" must "select dispatcher from empty Props"
// (DispatcherSelectorSpec.scala:70-77).
#[test]
fn dispatcher_selector_must_select_dispatcher_from_empty_props() {
  let mut kit = spec_test_kit();
  let ping_pong = kit.spawn_with_props(ping_pong(), Props::empty().with_dispatcher_from_config(PING_PONG_DISPATCHER));
  assert_on_ping_pong_dispatcher(&thread_of(&kit, &ping_pong));
  kit.shutdown_test_kit();
}

// "DispatcherSelector" must "select dispatcher from DispatcherSelector"
// (DispatcherSelectorSpec.scala:79-86).
#[test]
fn dispatcher_selector_must_select_dispatcher_from_dispatcher_selector() {
  let mut kit = spec_test_kit();
  let ping_pong = kit.spawn_with_props(ping_pong(), DispatcherSelector::from_config(PING_PONG_DISPATCHER));
  assert_on_ping_pong_dispatcher(&thread_of(&kit, &ping_pong));
  kit.shutdown_test_kit();
}

// "DispatcherSelector" must "detect unknown dispatcher from config"
// (DispatcherSelectorSpec.scala:88-94).
#[test]
fn dispatcher_selector_must_detect_unknown_dispatcher_from_config() {
  let mut kit = spec_test_kit();
  let probe = kit.create_test_probe::<Pong>();
  LoggingTestKit::error("Spawn failed").expect(kit.system(), || {
    let actor = kit.spawn_with_props(ping_pong(), DispatcherSelector::from_config("unknown"));
    probe.expect_terminated(&actor);
  });
  kit.shutdown_test_kit();
}

// "DispatcherSelector" must "select same dispatcher as parent"
// (DispatcherSelectorSpec.scala:96-107).
#[test]
fn dispatcher_selector_must_select_same_dispatcher_as_parent() {
  let mut kit = spec_test_kit();
  let parent = kit.spawn_with_props(Spawn::spawner(), DispatcherSelector::from_config(PING_PONG_DISPATCHER));
  let child_probe = kit.create_test_probe::<ActorRef<Ping>>();
  parent.tell(Spawn::new(ping_pong(), "child", DispatcherSelector::same_as_parent(), child_probe.actor_ref().clone()));

  let child = child_probe.receive_message();
  assert_on_ping_pong_dispatcher(&thread_of(&kit, &child));
  kit.shutdown_test_kit();
}

// "DispatcherSelector" must "select same dispatcher as parent, several levels"
// (DispatcherSelectorSpec.scala:109-121).
#[test]
fn dispatcher_selector_must_select_same_dispatcher_as_parent_several_levels() {
  let mut kit = spec_test_kit();
  let guardian = kit.spawn_with_props(Spawn::spawner(), DispatcherSelector::from_config(PING_PONG_DISPATCHER));
  let parent_probe = kit.create_test_probe::<ActorRef<Spawn>>();
  guardian.tell(Spawn::new(
    Spawn::spawner(),
    "parent",
    DispatcherSelector::same_as_parent(),
    parent_probe.actor_ref().clone(),
  ));
  let parent = parent_probe.receive_message();
  let child_probe = kit.create_test_probe::<ActorRef<Ping>>();
  parent.tell(Spawn::new(ping_pong(), "child", DispatcherSelector::same_as_parent(), child_probe.actor_ref().clone()));

  let child = child_probe.receive_message();
  assert_on_ping_pong_dispatcher(&thread_of(&kit, &child));
  kit.shutdown_test_kit();
}

// "DispatcherSelector" must "use default dispatcher if selecting parent
// dispatcher for user guardian" (DispatcherSelectorSpec.scala:123-138).
#[test]
fn dispatcher_selector_must_use_default_dispatcher_if_selecting_parent_dispatcher_for_user_guardian() {
  let sys = ActorSystem::with_setup_and_props(
    ping_pong(),
    "DispatcherSelectorSpec2",
    Arc::new(ChannelBoundary::new()),
    setup(dispatchers()),
    DispatcherSelector::same_as_parent(),
  );
  let probe = TestProbe::<Pong>::new(&sys);
  sys.tell(Ping(probe.actor_ref().clone()));

  let response = probe.receive_message().0;
  assert!(
    response.starts_with("DispatcherSelectorSpec2-pekko.actor.default-dispatcher"),
    "unexpected thread: {response}"
  );
  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}
