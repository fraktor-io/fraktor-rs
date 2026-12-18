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

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SpawnProtocolSpec.scala`
//! (all 6 cases: 4 in `SpawnProtocolSpec` and 2 in `StubbedSpawnProtocolSpec`).

use std::{sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  props::Props,
  spawn_protocol::SpawnProtocol,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{
    effect::spawned::{Spawned, SpawnedAnonymous},
    effect::Effect,
    BehaviorTestKit, TestInbox,
  },
  test_probe::TestProbe,
  TestKitSettings,
};

#[derive(Clone, Debug)]
struct Ping {
  reply_to: ActorRef<Pong>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Pong;

fn target() -> Behavior<Ping> {
  Behaviors::receive_message(|ping: Ping| {
    ping.reply_to.tell(Pong);
    Behaviors::same()
  })
}

// SpawnProtocolSpec.scala L46-56: "spawn child actor"
#[test]
fn spawn_behavior_must_spawn_child_actor() {
  let mut kit = ActorTestKit::new("SpawnProtocolSpec");
  let parent_reply = kit.create_test_probe::<ActorRef<Ping>>();
  let parent = kit.spawn_named(SpawnProtocol::behavior(), "parent");
  parent.tell(SpawnProtocol::spawn(target(), "child", Props::empty(), parent_reply.actor_ref().clone()));

  let child = parent_reply.receive_message();
  assert_eq!(child.path().name(), "child");
  assert_eq!(child.path().parent().name(), "parent");

  let child_reply = kit.create_test_probe::<Pong>();
  child.tell(Ping { reply_to: child_reply.actor_ref().clone() });
  child_reply.expect_message(Pong);

  kit.shutdown_test_kit();
}

// SpawnProtocolSpec.scala L58-68: "have nice API for ask"
#[test]
fn spawn_behavior_must_have_nice_api_for_ask() {
  let mut kit = ActorTestKit::new("SpawnProtocolSpecAsk");
  let parent = kit.spawn_named(SpawnProtocol::behavior(), "parent2");
  let ask_timeout = kit.test_kit_settings().dilated(Duration::from_secs(5));
  let parent_reply = kit.create_test_probe::<ActorRef<Ping>>();
  let parent_reply_ref = parent_reply.actor_ref().clone();

  kit.spawn(Behaviors::setup(move |ctx| {
    ctx.ask(
      &parent,
      ask_timeout,
      move |reply_to| SpawnProtocol::spawn(target(), "child", Props::empty(), reply_to),
      |res| res.expect("ask SpawnProtocol::spawn must succeed"),
    );
    let reply_ref = parent_reply_ref.clone();
    Behaviors::receive_message(move |child: ActorRef<Ping>| {
      reply_ref.tell(child);
      Behaviors::stopped()
    })
  }));

  let child = parent_reply.receive_message();
  let child_reply = kit.create_test_probe::<Pong>();
  child.tell(Ping { reply_to: child_reply.actor_ref().clone() });
  child_reply.expect_message(Pong);

  kit.shutdown_test_kit();
}

// SpawnProtocolSpec.scala L70-84: "be possible to use as guardian behavior"
#[test]
fn spawn_behavior_must_be_possible_to_use_as_guardian_behavior() {
  let settings = TestKitSettings::new();
  let sys = ActorSystem::new(SpawnProtocol::behavior(), "SpawnProtocolSpec2", Arc::new(ChannelBoundary::new()));
  let guardian_reply = TestProbe::<ActorRef<Ping>>::with_settings(&sys, "guardianReply", settings);

  sys.tell(SpawnProtocol::spawn(target(), "child1", Props::empty(), guardian_reply.actor_ref().clone()));
  sys.classic().downgrade().run_until_idle();
  let child1 = guardian_reply.receive_message();
  assert_eq!(format!("/{}", child1.path().elements().join("/")), "/user/child1");

  sys.tell(SpawnProtocol::spawn(target(), "child2", Props::empty(), guardian_reply.actor_ref().clone()));
  sys.classic().downgrade().run_until_idle();
  let child2 = guardian_reply.receive_message();
  assert_eq!(format!("/{}", child2.path().elements().join("/")), "/user/child2");

  sys.terminate();
  sys.classic().downgrade().run_until_idle();
  assert!(
    matches!(sys.when_terminated().result(), Some(Ok(_))),
    "guardian system must terminate cleanly after SpawnProtocol test"
  );
}

// SpawnProtocolSpec.scala L86-107: "spawn with unique name when given name is taken"
#[test]
fn spawn_behavior_must_spawn_with_unique_name_when_given_name_is_taken() {
  let mut kit = ActorTestKit::new("SpawnProtocolSpecUniqueName");
  let parent_reply = kit.create_test_probe::<ActorRef<Ping>>();
  let parent = kit.spawn_named(SpawnProtocol::behavior(), "parent3");

  parent.tell(SpawnProtocol::spawn(target(), "child", Props::empty(), parent_reply.actor_ref().clone()));
  let child0 = parent_reply.receive_message();
  assert_eq!(child0.path().name(), "child");

  parent.tell(SpawnProtocol::spawn(target(), "child", Props::empty(), parent_reply.actor_ref().clone()));
  let child1 = parent_reply.receive_message();
  assert_eq!(child1.path().name(), "child-1");

  // take the generated name
  parent.tell(SpawnProtocol::spawn(target(), "child-2", Props::empty(), parent_reply.actor_ref().clone()));
  let child2 = parent_reply.receive_message();
  assert_eq!(child2.path().name(), "child-2");

  // "child" is taken, and also "child-1" and "child-2"
  parent.tell(SpawnProtocol::spawn(target(), "child", Props::empty(), parent_reply.actor_ref().clone()));
  let child3 = parent_reply.receive_message();
  assert_eq!(child3.path().name(), "child-3");

  kit.shutdown_test_kit();
}

// StubbedSpawnProtocolSpec (SpawnProtocolSpec.scala L116-123): "spawn with given name"
#[test]
fn stubbed_spawn_behavior_must_spawn_with_given_name() {
  let parent_reply = TestInbox::<ActorRef<Ping>>::new();
  let mut testkit = BehaviorTestKit::new(SpawnProtocol::behavior());
  let child_behavior = target();

  testkit.run(SpawnProtocol::spawn(child_behavior.clone(), "child", Props::empty(), parent_reply.actor_ref().clone()));
  let child = parent_reply.receive_message();
  assert_eq!(child.path().name(), "child");
  testkit.expect_effect(&Effect::Spawned(Spawned::new(child_behavior, "child")));
}

// StubbedSpawnProtocolSpec (SpawnProtocolSpec.scala L125-132): "spawn anonymous when name
// undefined"
#[test]
fn stubbed_spawn_behavior_must_spawn_anonymous_when_name_undefined() {
  let parent_reply = TestInbox::<ActorRef<Ping>>::new();
  let mut testkit = BehaviorTestKit::new(SpawnProtocol::behavior());
  let child_behavior = target();

  testkit.run(SpawnProtocol::spawn(child_behavior.clone(), "", Props::empty(), parent_reply.actor_ref().clone()));
  let child = parent_reply.receive_message();
  assert!(
    child.path().name().starts_with('$'),
    "expected anonymous child name starting with '$', got {}",
    child.path().name()
  );
  testkit.expect_effect(&Effect::SpawnedAnonymous(SpawnedAnonymous::new(child_behavior)));
}
