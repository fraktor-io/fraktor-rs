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
//! `actor-testkit-typed/.../testkit/typed/javadsl/ActorTestKitTest.java`.
//!
//! Covers all 4 upstream cases. Upstream finds the test class on the call stack
//! (`TestKitUtils.scala:35-65`) and expects `ActorTestKitTest`. Rust has no test
//! class, so the file of the calling test stands for it, and the ports expect
//! the name of this file.

use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const THIS_FILE: &str = "actor_test_kit_java_test";

/// The upstream test class with its `testKit` field, which
/// `JUnitJupiterTestKitBuilder` names from the call stack of the field's
/// initializer (`JUnitJupiterTestKitBuilder.scala:33`).
struct ActorTestKitTest {
  test_kit: ActorTestKit,
}

impl ActorTestKitTest {
  fn new() -> Self {
    Self { test_kit: ActorTestKit::create() }
  }
}

// ActorTestKitTest.java L33-36: systemNameShouldComeFromTestClassViaJunitResource
#[test]
fn system_name_should_come_from_test_class_via_junit_resource() {
  let test = ActorTestKitTest::new();
  assert_eq!(test.test_kit.system().name(), THIS_FILE);
}

// ActorTestKitTest.java L38-46: systemNameShouldComeFromTestClass
#[test]
fn system_name_should_come_from_test_class() {
  let mut test_kit2 = ActorTestKit::create();
  let name = test_kit2.system().name().to_owned();
  test_kit2.shutdown_test_kit();
  assert_eq!(name, THIS_FILE);
}

// ActorTestKitTest.java L49-57: systemNameShouldComeFromGivenClassName
#[test]
fn system_name_should_come_from_given_class_name() {
  let mut test_kit2 = ActorTestKit::new("java.util.HashMap");
  let name = test_kit2.system().name().to_owned();
  test_kit2.shutdown_test_kit();
  assert_eq!(name, "HashMap");
}

// ActorTestKitTest.java L60-69: testKitShouldSpawnActor
#[test]
fn test_kit_should_spawn_actor() {
  let kit = ActorTestKit::new("ActorTestKitTestSpawn");
  let probe = kit.create_test_probe::<()>();
  let probe_ref = probe.actor_ref().clone();

  let _actor = kit.spawn(Behaviors::setup::<(), _>(move |_| {
    probe_ref.tell(());
    Behaviors::same()
  }));

  probe.receive_message();
}
