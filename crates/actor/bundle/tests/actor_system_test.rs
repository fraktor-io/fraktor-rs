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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
// actor-tests/src/test/java/org/apache/pekko/actor/ActorSystemTest.java
//
// The original's `getWhenTerminated` is the port's `when_terminated`, and its
// `CompletionStage.get(2, SECONDS)` is `try_await_result` with the same limit.
// The wait drives the system (`attach_wait_driver`), so the 2 seconds cover the
// whole termination from `terminate`, as the original's wait does.
// The original's try-with-resources closes the system at the end of the
// block; the port's system is ended by `Drop` at the end of its scope.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::Arc;
use std::time::Instant;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;

fn system() -> ActorSystem {
  ActorSystem::new("ActorSystemTest", Arc::new(ChannelBoundary::new()))
}

#[test]
fn test_get_when_terminated() {
  const LIMIT: Duration = Duration::from_secs(2);
  let system = system();
  attach_wait_driver(&system);
  let terminated = system.when_terminated();
  let limit = TestTimeFactor::from_env().dilated(LIMIT);
  let started = Instant::now();
  system.terminate();
  let outcome = terminated
    .try_await_result(limit.saturating_sub(started.elapsed()))
    .expect("the system ends within 2 seconds of terminate");
  assert!(outcome.is_ok(), "{outcome:?}");
  assert!(started.elapsed() <= limit, "the termination took {:?}", started.elapsed());
}

#[test]
fn test_get_when_terminated_without_termination() {
  let system = system();
  assert!(!system.when_terminated().is_completed());
}

#[test]
fn test_try_with_resources() {
  let terminated = {
    let system = ActorSystem::new("default", Arc::new(ChannelBoundary::new()));
    system.when_terminated()
  };
  assert!(terminated.is_completed());
}
