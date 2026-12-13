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
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/ActorSystemTest.java`.
//!
//! All three cases are ported: `testGetWhenTerminated`,
//! `testGetWhenTerminatedWithoutTermination`, and `testTryWithResources`.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed::{actor_system::ActorSystem, behavior::Behaviors};

// ActorSystemTest.java L28-34: testGetWhenTerminated
#[test]
fn test_get_when_terminated() {
  let system = ActorSystem::new(Behaviors::empty::<()>(), "GetWhenTerminatedSystem", Arc::new(ChannelBoundary::new()));
  let _termination = system.terminate();
  system.classic().downgrade().run_until_idle();
  assert!(
    matches!(system.when_terminated().result(), Some(Ok(_))),
    "when_terminated must complete normally after terminate"
  );
}

// ActorSystemTest.java L37-41: testGetWhenTerminatedWithoutTermination
#[test]
fn test_get_when_terminated_without_termination() {
  let system =
    ActorSystem::new(Behaviors::empty::<()>(), "GetWhenTerminatedWithoutTermination", Arc::new(ChannelBoundary::new()));
  assert!(!system.when_terminated().is_completed(), "when_terminated must stay incomplete before terminate");
}

// ActorSystemTest.java L44-52: testTryWithResources
#[test]
fn test_try_with_resources() {
  let when_terminated = {
    let system = ActorSystem::new(Behaviors::empty::<()>(), "TryWithResourcesSystem", Arc::new(ChannelBoundary::new()));
    system.when_terminated()
  };
  assert!(when_terminated.is_completed(), "dropping ActorSystem must complete when_terminated");
}
