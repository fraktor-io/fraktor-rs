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

//! #1513: closing the scheduler of a system on a real clock waits for the
//! tick its driver runs, up to the scheduler's `shutdown-timeout`
//! (`LightArrayRevolverScheduler.scala:188-206`). When the wait runs out,
//! the system's end goes on without the tasks that run on close, and the
//! default dispatcher's `reportFailure` publishes the `TimeoutException`
//! (`AbstractDispatcher.scala:220-224`, `reference.conf:971-975`).

use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_testkit::test_kit_extension::TestKitSettings;

/// Keeps the source, message and cause of every Error the system logs.
#[derive(Default)]
struct Errors(Mutex<Vec<(String, String, Option<String>)>>);

impl EventSink for Errors {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.0.lock().unwrap().push((
        event.log_source().to_string(),
        event.message().expect("the event carries a message").to_string(),
        event.cause_name().map(ToString::to_string),
      ));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

#[test]
fn the_end_of_a_system_goes_on_without_the_tasks_left_when_its_scheduler_driver_outlasts_the_shutdown_timeout() {
  let probe = ActorSystem::new("SchedulerCloseTimeoutProbe", Arc::new(ChannelBoundary::new()));
  let settings = TestKitSettings::from_system(&probe);
  drop(probe.terminate());
  let timeout = settings.dilated(Duration::from_millis(100));
  let scheduler_settings = SchedulerSettings::new(Duration::from_millis(10)).with_shutdown_timeout(timeout);
  let mut system = ActorSystem::with_setup(
    "SchedulerCloseTimeout",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(scheduler_settings),
  );
  let errors = Arc::new(Errors::default());
  system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
  let scheduler = system.scheduler();
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let (started, in_tick) = mpsc::channel();
  let (release, released) = mpsc::channel::<()>();
  let started = Mutex::new(started);
  let released = Mutex::new(released);
  let limit = settings.dilated(Duration::from_secs(10));
  scheduler
    .schedule_once(
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(move || {
        started.lock().unwrap().send(()).unwrap();
        released.lock().unwrap().recv_timeout(limit).unwrap_or_default();
      })),
      Arc::clone(&executor),
    )
    .expect("the blocking task is scheduled");
  let on_close = Arc::new(AtomicUsize::new(0));
  let ran = Arc::clone(&on_close);
  scheduler
    .schedule_once(
      Duration::from_secs(60),
      Arc::new(FnSchedulerTask::run_on_close(move || {
        ran.fetch_add(1, Ordering::SeqCst);
      })),
      executor,
    )
    .expect("the task run on close is scheduled");
  in_tick.recv_timeout(settings.dilated(Duration::from_secs(5))).expect("the driver runs the blocking task");

  system.terminate_and_run();
  release.send(()).unwrap();

  assert_eq!(on_close.load(Ordering::SeqCst), 0, "nothing runs on close after the wait ran out");
  let millis = timeout.as_millis();
  let expected = (
    String::from("org.apache.pekko.dispatch.Dispatcher"),
    format!("Future timed out after [{millis} milliseconds]"),
    Some(String::from("java.util.concurrent.TimeoutException")),
  );
  assert!(errors.0.lock().unwrap().contains(&expected), "{:?}", errors.0.lock().unwrap());
}
