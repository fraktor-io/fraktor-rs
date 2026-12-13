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

//! Port of Pekko v2.0.0
//! `actor-testkit-typed/.../testkit/typed/scaladsl/ActorTestKitSpec.scala`.
//!
//! Six of the 19 cases are ported here.

use fraktor_actor_typed::behavior::Behaviors;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

// ActorTestKitSpec.scala L58-64: "use name from given class name with replaced package name"
#[test]
fn uses_name_from_given_class_name_with_replaced_package_name() {
  let mut testkit2 = ActorTestKit::new("scala.collection.immutable.Vector");
  let name = testkit2.system().name().to_owned();
  testkit2.shutdown_test_kit();
  assert_eq!(name, "Vector");
}

// ActorTestKitSpec.scala L66-72: "use sanitized name if passed invalid characters"
#[test]
fn uses_sanitized_name_if_passed_invalid_characters() {
  let mut testkit2 = ActorTestKit::new("actor~!sys-tem&Name#1%(with*invalid^ch@racter$)`");
  let name = testkit2.system().name().to_owned();
  testkit2.shutdown_test_kit();
  assert_eq!(name, "actor__sys-tem_Name_1__with_invalid_ch_racter___");
}

// ActorTestKitSpec.scala L74-81: "use the same name if passed valid ActorSystem name"
#[test]
fn uses_the_same_name_if_passed_valid_actor_system_name() {
  let valid_actor_system_name_chars = "abcdefghijklmnopqrstuvwxyz-ABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789_";
  let mut testkit2 = ActorTestKit::new(valid_actor_system_name_chars);
  let name = testkit2.system().name().to_owned();
  testkit2.shutdown_test_kit();
  assert_eq!(name, valid_actor_system_name_chars);
}

// ActorTestKitSpec.scala L83-91: "spawn an actor"
#[test]
fn spawns_an_actor() {
  let kit = ActorTestKit::new("ActorTestKitSpecSpawn");
  let probe = kit.create_test_probe::<bool>();
  let probe_ref = probe.actor_ref().clone();

  let _actor = kit.spawn(Behaviors::setup::<(), _>(move |_| {
    probe_ref.tell(true);
    Behaviors::empty()
  }));

  assert!(probe.receive_message());
}

// ActorTestKitSpec.scala L93-101: "spawn a named actor"
#[test]
fn spawns_a_named_actor() {
  let kit = ActorTestKit::new("ActorTestKitSpecSpawnNamed");
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();

  let _actor = kit.spawn_named(
    Behaviors::setup::<(), _>(move |context| {
      probe_ref.tell(context.self_ref().path().name().to_owned());
      Behaviors::empty()
    }),
    "name",
  );

  assert_eq!(probe.receive_message(), "name");
}

// ActorTestKitSpec.scala L103-108: "stop the actor system"
#[test]
fn stops_the_actor_system() {
  let mut testkit2 = ActorTestKit::new("ActorTestKitSpecStop");
  testkit2.shutdown_test_kit();
  assert!(testkit2.system().when_terminated().is_completed(), "shutdown_test_kit must terminate the actor system");
}
