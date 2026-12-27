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
use std::cell::RefCell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::filter::{LoggingFilter, LoggingFilterSetup};
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, Error, EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, Scheduler, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_port::ExecutionFailure;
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

/// Lets every level pass. It holds the scheduler, whose thread logs through it.
#[derive(Default)]
struct OpenFilter {
  scheduler: OnceLock<Arc<dyn Scheduler>>,
}

impl LoggingFilter for OpenFilter {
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

/// Runs a task inline, and fails when it reports a failure. So a failing task takes the
/// thread of the scheduler with it.
struct FailingReports;

impl TaskExecutor for FailingReports {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }

  fn report_failure_with_cause(
    &self,
    _message: Option<&str>,
    _cause_type: &'static str,
    _cause: Option<Box<dyn Any + Send>>,
  ) {
    panic!("the report failed");
  }
}

thread_local! {
  /// The thread of a [`Stuck`] scheduler drops this when it ends, after it has logged
  /// its uncaught failure.
  static LIFETIME: RefCell<Option<mpsc::Sender<()>>> = const { RefCell::new(None) };
}

/// A system that has ended while a task still held the thread of its scheduler.
struct Stuck {
  /// Owns the subscriber that writes `uncaught`, so it is ended after `system`.
  probe: ActorSystem,
  settings: TestKitSettings,
  system: Option<ActorSystem>,
  fail: mpsc::Sender<()>,
  uncaught: Arc<Mutex<Vec<String>>>,
  filter: Weak<OpenFilter>,
  /// The task holds this until it has unwound.
  task: Weak<()>,
  /// Disconnected once the thread of the scheduler has ended.
  lifetime: mpsc::Receiver<()>,
}

impl Stuck {
  fn new(name: &str) -> Self {
    let mut probe = ActorSystem::new("StuckSchedulerProbe", Arc::new(ChannelBoundary::new()));
    let settings = TestKitSettings::from_system(&probe);
    let scheduler_settings = SchedulerSettings::new(Duration::from_millis(10))
      .with_shutdown_timeout(settings.dilated(Duration::from_millis(50)));
    let made = Arc::new(Mutex::new(Weak::new()));
    let filter_made = Arc::clone(&made);
    let filter_setup = LoggingFilterSetup::new(move |_stream| {
      let filter = Arc::new(OpenFilter::default());
      *filter_made.lock().unwrap() = Arc::downgrade(&filter);
      filter as Arc<dyn LoggingFilter>
    });
    let mut system = ActorSystem::with_setup(
      name,
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(scheduler_settings).with_setup(filter_setup),
    );
    let scheduler = system.scheduler();
    let filter = made.lock().unwrap().clone();
    let cycle = filter.upgrade().map(|filter| filter.scheduler.set(Arc::clone(&scheduler)).is_ok());
    assert_eq!(cycle, Some(true), "the filter holds the scheduler");
    let uncaught = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&uncaught);
    let listener = probe.function_ref("uncaught-failures", move |_sender, message| {
      let line = message.downcast_ref::<Error>().and_then(|error| error.message().map(String::from));
      seen.lock().unwrap().extend(line.filter(|line| line.starts_with("Uncaught error from thread")));
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));

    let (started, in_tick) = mpsc::channel();
    let (fail, failing) = mpsc::channel::<()>();
    let (started, failing) = (Mutex::new(started), Mutex::new(failing));
    let (alive, lifetime) = mpsc::channel();
    let limit = settings.dilated(Duration::from_secs(10));
    let mark = Arc::new(());
    let task = Arc::downgrade(&mark);
    scheduler
      .schedule_once(
        Duration::from_millis(10),
        Arc::new(FnSchedulerTask::new(move || {
          let _mark = &mark;
          LIFETIME.set(Some(alive.clone()));
          started.lock().unwrap().send(()).unwrap();
          failing.lock().unwrap().recv_timeout(limit).unwrap_or_default();
          panic!("the task failed late");
        })),
        Arc::new(FailingReports),
      )
      .expect("the blocking task is scheduled");
    in_tick.recv_timeout(settings.dilated(Duration::from_secs(5))).expect("the scheduler runs the blocking task");
    system.terminate_and_run();
    Self { probe, settings, system: Some(system), fail, uncaught, filter, task, lifetime }
  }

  /// Lets the task fail, and waits until the thread of the scheduler has ended.
  ///
  /// The thread takes the log of the system back while it logs its failure, so a line in
  /// `uncaught` does not yet mean that it has let go of the filter.
  fn fail_late(&self) {
    self.fail.send(()).expect("the task still holds the thread");
    assert_eq!(
      self.lifetime.recv_timeout(self.settings.dilated(Duration::from_secs(5))),
      Err(mpsc::RecvTimeoutError::Disconnected),
      "the thread of the scheduler ends after the failure"
    );
    assert_eq!(self.task.strong_count(), 0, "the thread of the scheduler has let go of its task");
  }
}

/// The handler of uncaught failures belongs to the system in Pekko
/// (`ActorSystem.scala:875-880, 926-927`), so it also logs a failure that comes after the
/// scheduler has given up on its thread (`LightArrayRevolverScheduler.scala:199`, #2829).
#[test]
fn a_thread_that_fails_after_the_shutdown_timeout_is_logged_as_long_as_the_system_lives() {
  let mut stuck = Stuck::new("StuckSchedulerLives");

  stuck.fail_late();

  assert_eq!(*stuck.uncaught.lock().unwrap(), ["Uncaught error from thread [StuckSchedulerLives-scheduler-1]"]);
  drop(stuck.system.take());
  assert!(stuck.filter.upgrade().is_none(), "the logging filter outlives its system");
  drop(stuck.probe.terminate());
}

/// The thread that is still stuck keeps nothing of a system that was dropped, though the
/// filter holds the scheduler. Its late failure has nowhere to go (#2829).
#[test]
fn a_thread_stuck_in_the_scheduler_does_not_keep_a_dropped_system() {
  let mut stuck = Stuck::new("StuckSchedulerDropped");

  drop(stuck.system.take());

  assert_eq!(stuck.task.strong_count(), 1, "the task still holds the thread");
  assert!(stuck.filter.upgrade().is_none(), "the stuck thread keeps the logging filter");
  stuck.fail_late();
  assert!(stuck.uncaught.lock().unwrap().is_empty());
  drop(stuck.probe.terminate());
}
