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

//! Unit tests for [`ManualTime`](super::ManualTime).

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_typed_kernel::behavior::Behaviors;

use crate::{actor_test_kit::ActorTestKit, ManualTime};

#[test]
#[should_panic(expected = "ActorSystem not configured with explicitly triggered scheduler")]
fn from_system_panics_when_manual_time_config_is_missing() {
  let kit = ActorTestKit::new("ManualTimeMissingConfig");
  let _manual = ManualTime::from_system(kit.system());
}

#[test]
fn cloned_config_gives_each_system_an_independent_manual_scheduler() {
  let config = ManualTime::config();
  let mut first_kit = ActorTestKit::with_setup("ManualTimeFirst", config.clone());
  let mut second_kit = ActorTestKit::with_setup("ManualTimeSecond", config);
  let first_time = ManualTime::from_system(first_kit.system());
  let second_time = ManualTime::from_system(second_kit.system());

  let first_runs = Arc::new(AtomicUsize::new(0));
  let second_runs = Arc::new(AtomicUsize::new(0));

  let first_counter = Arc::clone(&first_runs);
  let _first = first_kit
    .system()
    .scheduler()
    .schedule_once(
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(move || {
        first_counter.fetch_add(1, Ordering::Relaxed);
      })),
      first_kit.system().execution_context(),
    )
    .expect("first schedule_once must succeed");

  let second_counter = Arc::clone(&second_runs);
  let _second = second_kit
    .system()
    .scheduler()
    .schedule_once(
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(move || {
        second_counter.fetch_add(1, Ordering::Relaxed);
      })),
      second_kit.system().execution_context(),
    )
    .expect("second schedule_once must succeed");

  first_time.time_passes(Duration::from_millis(10));
  assert_eq!(first_runs.load(Ordering::Relaxed), 1);
  assert_eq!(second_runs.load(Ordering::Relaxed), 0);

  second_time.time_passes(Duration::from_millis(10));
  assert_eq!(second_runs.load(Ordering::Relaxed), 1);

  first_kit.shutdown_test_kit();
  second_kit.shutdown_test_kit();
}

#[test]
fn an_actor_holding_the_controller_does_not_keep_its_system_alive() {
  let mut kit = ActorTestKit::with_setup("ManualTimeWeakSystem", ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let held = manual_time.clone();
  kit.spawn(Behaviors::receive_message(move |(): ()| {
    held.time_passes(Duration::ZERO);
    Behaviors::same()
  }));
  manual_time.time_passes(Duration::from_millis(1));
  kit.shutdown_test_kit();
  drop(kit);

  let outcome = catch_unwind(AssertUnwindSafe(|| manual_time.time_passes(Duration::from_millis(1))));
  let payload = outcome.expect_err("the system is gone once the kit is dropped");
  let message = payload.downcast_ref::<String>().map(String::as_str).unwrap_or_default();
  assert!(message.contains("is gone"), "unexpected panic: {message}");
}

#[test]
fn a_busy_mailbox_does_not_starve_the_manual_clock() {
  let mut kit = ActorTestKit::with_setup("ManualTimeBusyMailbox", ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let delivered = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&delivered);
  let busy = kit.spawn(Behaviors::receive_message(move |(): ()| {
    counter.fetch_add(1, Ordering::Relaxed);
    Behaviors::same()
  }));
  let backlog = 2048;
  for _ in 0..backlog {
    busy.tell(());
  }
  let at_tick = Arc::new(AtomicUsize::new(backlog));
  let observed = Arc::clone(&at_tick);
  let _scheduled = kit
    .system()
    .scheduler()
    .schedule_once(
      Duration::from_millis(1),
      Arc::new(FnSchedulerTask::new(move || {
        observed.store(delivered.load(Ordering::Relaxed), Ordering::Relaxed);
      })),
      kit.system().execution_context(),
    )
    .expect("schedule_once must succeed");

  manual_time.time_passes(Duration::from_millis(1));
  assert!((1..backlog).contains(&at_tick.load(Ordering::Relaxed)));
  kit.shutdown_test_kit();
}
