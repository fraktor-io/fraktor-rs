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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SchedulerSpec.scala`.

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};

/// Port of `SchedulerSpec.compileOnly` (`SchedulerSpec.scala:20-28`):
/// verifies scheduling closures with `schedule_with_fixed_delay`,
/// `schedule_at_fixed_rate`, and `schedule_once` on the typed `Scheduler`.
#[test]
fn typed_scheduler_accepts_fixed_delay_fixed_rate_and_once_closures() {
  let mut kit = ActorTestKit::with_setup("SchedulerSpec", ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let scheduler = kit.system().scheduler();
  let executor = kit.system().execution_context();

  let fixed_delay_runs = Arc::new(AtomicUsize::new(0));
  let fixed_rate_runs = Arc::new(AtomicUsize::new(0));
  let once_runs = Arc::new(AtomicUsize::new(0));

  let fixed_delay_counter = Arc::clone(&fixed_delay_runs);
  let fixed_delay = scheduler
    .schedule_with_fixed_delay(
      Duration::from_millis(10),
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(move || {
        fixed_delay_counter.fetch_add(1, Ordering::Relaxed);
      })),
      Arc::clone(&executor),
    )
    .expect("schedule_with_fixed_delay must succeed");

  let fixed_rate_counter = Arc::clone(&fixed_rate_runs);
  let fixed_rate = scheduler
    .schedule_at_fixed_rate(
      Duration::from_millis(10),
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(move || {
        fixed_rate_counter.fetch_add(1, Ordering::Relaxed);
      })),
      Arc::clone(&executor),
    )
    .expect("schedule_at_fixed_rate must succeed");

  let once_counter = Arc::clone(&once_runs);
  let _once = scheduler
    .schedule_once(
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(move || {
        once_counter.fetch_add(1, Ordering::Relaxed);
      })),
      executor,
    )
    .expect("schedule_once must succeed");

  manual_time.time_passes(Duration::from_millis(20));

  assert_eq!(fixed_delay_runs.load(Ordering::Relaxed), 2);
  assert_eq!(fixed_rate_runs.load(Ordering::Relaxed), 2);
  assert_eq!(once_runs.load(Ordering::Relaxed), 1);

  assert!(fixed_delay.cancel());
  assert!(fixed_rate.cancel());
  kit.shutdown_test_kit();
}
