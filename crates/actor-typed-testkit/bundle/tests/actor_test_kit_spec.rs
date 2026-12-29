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
//! Eleven of the 19 cases are ported here, along with Rust alternative tests
//! for explicit naming and typed `ActorSystemSetup`/`TestKitSettings`
//! configuration.

use std::{sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    setup::{ActorSystemSetup, Setup},
    ClassicActorSystemProvider, Dropped as ClassicDropped, UnhandledMessage as ClassicUnhandledMessage,
  },
  message::Message,
};
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, behavior::Behaviors};
use fraktor_testkit::test_kit::TestProbe as ClassicTestProbe;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestKitSettings};

#[derive(Debug, PartialEq, Eq)]
struct SpecificConfig {
  enabled: bool,
}

impl Setup for SpecificConfig {}

// ActorTestKitSpec.scala L41-49: "generate a test kit from the provided actor system"
#[test]
fn generates_a_test_kit_from_the_provided_actor_system() {
  let setup = ActorSystemSetup::empty().with_setup(SpecificConfig { enabled: true });
  let system =
    ActorSystem::with_setup(Behaviors::empty::<String>(), "TestActor", Arc::new(ChannelBoundary::new()), setup);
  let expected_path = system.path().clone();
  let mut testkit2 = ActorTestKit::from_system(system);
  assert_eq!(testkit2.system().name(), "TestActor");
  assert_eq!(testkit2.system().path(), &expected_path);
  assert_eq!(testkit2.system().classic().setup().get::<SpecificConfig>(), Some(&SpecificConfig { enabled: true }));

  // Verify spawn, stop, and typed event-stream probes work on an arbitrary ActorSystem<T>.
  let probe = testkit2.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  let child = testkit2.spawn_named(
    Behaviors::receive_message(move |msg: String| {
      reply.tell(msg);
      Behaviors::same()
    }),
    "echo-under-custom-guardian",
  );
  child.tell(String::from("ping"));
  probe.expect_message(String::from("ping"));
  testkit2.stop(&child);
  probe.expect_terminated(&child);
  testkit2.shutdown_test_kit();
}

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

// ActorTestKitSpec.scala L127-132: "have unique names for probes across untyped testkit"
#[test]
fn has_unique_names_for_probes_across_untyped_testkit() {
  let mut kit = ActorTestKit::new("ActorTestKitSpecUniqueProbes");
  let typed_probe = kit.create_test_probe::<()>();
  let classic_probe = ClassicTestProbe::new(kit.system_mut().classic_system_mut());
  assert_ne!(typed_probe.actor_ref().path().name(), classic_probe.ref_handle().path().name());
}

// ActorTestKitSpec.scala L134-139: "allow subscriptions for unhandled"
#[test]
fn allows_subscriptions_for_unhandled() {
  let kit = ActorTestKit::new("ActorTestKitSpecUnhandled");
  let probe = kit.create_unhandled_message_probe();
  let classic_ref = kit.system().classic().dead_letters();
  kit.system().classic().event_stream().publish(ClassicUnhandledMessage::new(
    Message::new(String::from("message")),
    classic_ref.clone(),
    classic_ref,
  ));
  assert_eq!(probe.receive_message().with_message::<String, _>(Clone::clone), Some(String::from("message")));
}

// ActorTestKitSpec.scala L141-145: "allow subscriptions for dead letters"
#[test]
fn allows_subscriptions_for_dead_letters() {
  let kit = ActorTestKit::new("ActorTestKitSpecDeadLetters");
  let probe = kit.create_dead_letter_probe();
  kit.system().dead_letters::<String>().tell(String::from("message"));
  assert_eq!(probe.receive_message().with_message::<String, _>(Clone::clone), Some(String::from("message")));
}

// ActorTestKitSpec.scala L147-151: "allow subscriptions for dropped messages"
#[test]
fn allows_subscriptions_for_dropped_messages() {
  let kit = ActorTestKit::new("ActorTestKitSpecDropped");
  let probe = kit.create_dropped_message_probe();
  kit.system().classic().event_stream().publish(ClassicDropped::new(
    String::from("message"),
    "it had gone bad",
    None,
    kit.system().classic().dead_letters(),
  ));
  assert_eq!(probe.receive_message().with_message::<String, _>(Clone::clone), Some(String::from("message")));
}

// Rust alternative test for typed configuration (ActorTestKitSpec.scala L110-125)
#[test]
fn configures_typed_setup_and_settings_without_hocon() {
  let setup = ActorSystemSetup::empty().with_setup(SpecificConfig { enabled: true });
  let settings = TestKitSettings::with_time_factor(2.5);
  let custom_kit = ActorTestKit::with_setup_and_settings("ActorTestKitSpecTypedConfig", setup, settings);
  assert_eq!(custom_kit.system().classic().setup().get::<SpecificConfig>(), Some(&SpecificConfig { enabled: true }));
  assert_eq!(custom_kit.test_kit_settings().time_factor(), 2.5);
  assert_eq!(custom_kit.test_kit_settings().single_expect_default_timeout(), Duration::from_millis(7500));
  let default_kit = ActorTestKit::new("ActorTestKitSpecDefaultConfig");
  assert_eq!(default_kit.system().classic().setup().get::<SpecificConfig>(), None);
  assert_eq!(default_kit.test_kit_settings(), TestKitSettings::new());
}

// Rust alternative test for explicit naming (ActorTestKitSpec.scala L37, L51, L162, L166, L190)
#[test]
fn uses_explicit_sanitized_names_across_constructors() {
  let kit_new = ActorTestKit::new("org.example.ExplicitSpec");
  assert_eq!(kit_new.system().name(), "ExplicitSpec");
  let kit_setup = ActorTestKit::with_setup("org.example.DerivedSpec", ActorSystemSetup::empty());
  assert_eq!(kit_setup.system().name(), "DerivedSpec");
}
