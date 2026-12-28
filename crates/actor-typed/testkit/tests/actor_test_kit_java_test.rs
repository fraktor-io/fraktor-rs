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
//! Two of the four cases are ported here: `system_name_should_come_from_given_class_name`
//! (L49) and `test_kit_should_spawn_actor` (L60). The other two (L34, L39:
//! JUnit extension / call-stack default naming) stay unported.

use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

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
