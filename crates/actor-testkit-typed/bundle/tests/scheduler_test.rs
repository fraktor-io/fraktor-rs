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

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/SchedulerTest.java`.
//!
//! Upstream only compiles `compileOnly`. The port runs the same calls under
//! [`ManualTime`] and counts the log lines of the scheduled closures.

use std::{sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_typed_kernel::logging::ActorLogger;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, ManualTime};

// `compileOnly` (SchedulerTest.java:20-34).
#[test]
fn the_scheduler_accepts_a_closure() {
  let mut kit = ActorTestKit::with_setup("SchedulerTest", ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let system = kit.system();
  let interval = Duration::from_millis(10);
  let woo = || {
    let log = system.log();
    Arc::new(FnSchedulerTask::new(move || {
      // `info` is a method of `dyn ActorLogger`, not of the `dyn ActorLogger + Send + Sync` that
      // `ActorSystem::log` returns.
      let log: &dyn ActorLogger = log.as_ref();
      log.info("Woo!");
    }))
  };

  let at_fixed_rate = system
    .scheduler()
    .schedule_at_fixed_rate(interval, interval, woo(), system.execution_context())
    .expect("the scheduler takes the periodic task");
  let once = system
    .scheduler()
    .schedule_once(interval, woo(), system.execution_context())
    .expect("the scheduler takes the task");

  let woos = |count| LoggingTestKit::info("Woo!").with_occurrences(count);
  woos(2).expect(system, || manual_time.time_passes(interval));
  assert!(!once.cancel(), "the task that runs once has run");
  woos(1).expect(system, || manual_time.time_passes(interval));
  assert!(at_fixed_rate.cancel(), "the periodic task runs until it is cancelled");
  kit.shutdown_test_kit();
}
