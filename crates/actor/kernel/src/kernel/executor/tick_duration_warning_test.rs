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

use super::*;

use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::logging::{LogEvent, LogLevel};

use crate::kernel::actor::actor_path::RootActorPath;
use core::any::Any;
use fraktor_actor_kernel_domain::actor::Address;
#[derive(Default)]
struct WarningSink {
  warnings: Mutex<Vec<Option<String>>>,
}

impl EventSink for WarningSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Warning {
      self.warnings.lock().unwrap().push(event.message().map(String::from));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

fn executor_with(settings: SchedulerSettings) -> Executor {
  let address = Address::new("pekko", "TickDuration");
  let root = RootActorPath::new(address);
  Executor::new_with_scheduler(
    ActorPath::from_root(root),
    Arc::new(ChannelBoundary::new()),
    settings,
    None,
    FatalErrorSettings::defaults(),
    false,
  )
}

fn install_event_stream(executor: &Executor, handle: &Arc<Executor>) {
  let stream = EventStream::new(
    WeakActorSystem::new(
      "TickDuration".to_string(),
      Arc::downgrade(handle),
      Arc::downgrade(&executor.boundary),
      executor.dead_letters_weak(),
      executor.scheduler_weak(),
      executor.default_task_executor_weak(),
    ),
    false,
  );
  executor.set_event_stream(stream);
}

fn expected_minimum() -> (Duration, &'static str) {
  if cfg!(windows) {
    (
      Duration::from_millis(10),
      "requirement failed: minimum supported pekko.scheduler.tick-duration on Windows is 10ms, adjusted to 10ms now.",
    )
  } else {
    (
      Duration::from_millis(1),
      "requirement failed: minimum supported pekko.scheduler.tick-duration is 1ms, adjusted to 1ms now.",
    )
  }
}

#[test]
fn a_raised_tick_warns_once_when_the_event_stream_is_installed() {
  let settings = SchedulerSettings::new(Duration::from_nanos(1)).with_error_on_tick_duration_verification_failed(false);
  let executor = executor_with(settings);
  let (minimum, warning) = expected_minimum();
  assert_eq!(executor.scheduler.wheel().expect("the system has a wheel").tick_duration(), minimum);
  assert!(
    (executor.scheduler.wheel().expect("the system has a wheel").max_frequency() - 1.0 / minimum.as_secs_f64()).abs()
      < 1e-9
  );

  let sink = Arc::new(WarningSink::default());
  executor.set_event_sink(sink.clone());
  assert!(sink.warnings.lock().unwrap().is_empty());

  let handle = Arc::new(Executor { shared: executor.shared.clone() });
  install_event_stream(&executor, &handle);
  install_event_stream(&executor, &handle);

  assert_eq!(*sink.warnings.lock().unwrap(), vec![Some(warning.to_string())]);
}

#[test]
fn a_supported_tick_does_not_warn() {
  let (minimum, _) = expected_minimum();
  let settings = SchedulerSettings::new(minimum).with_error_on_tick_duration_verification_failed(false);
  let executor = executor_with(settings);
  assert_eq!(executor.scheduler.wheel().expect("the system has a wheel").tick_duration(), minimum);

  let sink = Arc::new(WarningSink::default());
  executor.set_event_sink(sink.clone());
  let handle = Arc::new(Executor { shared: executor.shared.clone() });
  install_event_stream(&executor, &handle);

  assert!(sink.warnings.lock().unwrap().is_empty());
}
