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

//! #3990: the filter that the log of a system asks lives as long as the system
//! (`ActorSystem.scala:987-994`), and no longer. Without a filter of the user it is the
//! default one, which follows the level of the event stream (`Logging.scala:1621-1630`).

use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId, ExtensionPreparation};
use fraktor_actor_kernel::kernel::actor::logging::filter::{LoggingFilter, LoggingFilterSetup};
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, Error, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};

/// No task with this delay is due before the scheduler closes.
const NOT_BEFORE_CLOSE: Duration = Duration::from_secs(3600);

/// Lets everything pass, and keeps the event stream that it was made for.
struct Keeping {
  _stream: EventStream,
}

impl LoggingFilter for Keeping {
  fn is_error_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_warning_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_info_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }
}

/// Returns a setup with the filter, and where to find the filter once it is made.
fn keeping() -> (ActorSystemSetup, Arc<Mutex<Weak<Keeping>>>) {
  let made = Arc::new(Mutex::new(Weak::new()));
  let slot = Arc::clone(&made);
  let filter = LoggingFilterSetup::new(move |stream| {
    let filter = Arc::new(Keeping { _stream: stream.clone() });
    *slot.lock().expect("filter") = Arc::downgrade(&filter);
    filter
  });
  (ActorSystemSetup::empty().with_setup(filter), made)
}

struct Unprepared;

impl Extension for Unprepared {}

struct UnpreparedId;

impl ExtensionId for UnpreparedId {
  type Ext = Unprepared;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<Unprepared, ExtensionError> {
    Ok(Unprepared)
  }
}

/// Ends a system without a filter of the user, whose scheduler runs a failing task on
/// close, and returns how often that failure was logged. `level` is `pekko.loglevel`, and
/// `stdout_level` is `pekko.stdout-loglevel`.
fn failures_on_close(level: LogLevel, stdout_level: LogLevel) -> usize {
  let mut observer = ActorSystem::new("LevelObserver", Arc::new(ChannelBoundary::new()));
  let failures = Arc::new(Mutex::new(0));
  let seen = Arc::clone(&failures);
  let listener = observer.function_ref("errors", move |_sender, message| {
    let text = message.downcast_ref::<Error>().and_then(|error| error.message().map(str::to_owned));
    if text.as_deref() == Some("exception while executing timer task") {
      *seen.lock().expect("failures") += 1;
    }
  });
  let levels = LoggingSettings::defaults().with_log_level(level).with_stdout_log_level(stdout_level);
  let setup = ActorSystemSetup::empty().with_setup(levels);
  let mut system = ActorSystem::with_setup("Level", Arc::new(ChannelBoundary::new()), setup);
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
  let task = Arc::new(FnSchedulerTask::run_on_close(|| panic!("the task failed on close")));
  let booked = system.scheduler().schedule_once(NOT_BEFORE_CLOSE, task, Arc::new(InlineTaskExecutor::new()));
  booked.expect("the scheduler is open");

  system.terminate_and_run();

  drop(system);
  observer.terminate_and_run();
  let count = *failures.lock().expect("failures");
  count
}

/// Both levels are off, as in `LoggerSpec.scala:210-216`.
#[test]
fn a_task_that_fails_on_close_is_not_logged_when_logging_is_off() {
  assert_eq!(failures_on_close(LogLevel::Off, LogLevel::Off), 0);
}

/// The scheduler closes after the default loggers have stopped, and they leave the event
/// stream at the level of the standard out logger (`Logging.scala:92-111, 192-198`).
#[test]
fn a_task_that_fails_on_close_is_logged_at_the_level_of_the_standard_out_logger() {
  assert_eq!(failures_on_close(LogLevel::Off, LogLevel::Error), 1);
  assert_eq!(failures_on_close(LogLevel::Error, LogLevel::Off), 0);
}

#[test]
fn a_filter_that_keeps_the_event_stream_goes_with_its_system() {
  let (setup, made) = keeping();
  let mut system = ActorSystem::with_setup("Released", Arc::new(ChannelBoundary::new()), setup);
  let filter = made.lock().expect("filter").clone();

  system.terminate_and_run();
  assert!(filter.upgrade().is_some(), "the system keeps its filter");
  drop(system);

  assert!(filter.upgrade().is_none(), "the filter outlives its system");
}

#[test]
fn a_filter_that_keeps_the_event_stream_goes_with_a_refused_start() {
  let (setup, made) = keeping();
  let refused = ExtensionPreparation::new::<UnpreparedId>(|_| Err(ExtensionError::new("Refused", "the start fails")));

  let started = ActorSystem::try_with_setup("Refused", Arc::new(ChannelBoundary::new()), setup.with_setup(refused));

  assert!(started.is_err(), "the preparation fails");
  drop(started);
  assert!(made.lock().expect("filter").upgrade().is_none(), "the filter outlives the refused start");
}
