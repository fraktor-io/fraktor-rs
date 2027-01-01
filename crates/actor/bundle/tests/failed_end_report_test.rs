// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A log handler that panics at a report of the end of a system (#3999).
//!
//! Each termination callback of Pekko runs in `Future.andThen`
//! (`ActorSystem.scala:1335-1363`), and the scheduler stops in the one that was
//! registered first (`:1093`). `andThen` hands what a callback throws to
//! `reportFailure`, which publishes it to the log
//! (`AbstractDispatcher.scala:220-224`). What the log handler throws there fails
//! the future of that `andThen`, and so `whenTerminated`, while the callbacks
//! left still run.

use std::any::Any;
use std::panic::panic_any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::blocking::TerminationWaitError;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
  CoordinatedShutdownId, ShutdownPhaseConfig, UnknownReason,
};
use fraktor_actor_kernel::kernel::actor::actor_system::termination::TerminationFailure;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::system_driver::{DriveEnd, DriveStep, SystemDriver};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_port::scheduler::SchedulerCloseError;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::ProcessExit;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// What a handler raises. Its drop panics, so it ends the process when it drops
/// beside another panic.
struct Raised;

impl Drop for Raised {
  fn drop(&mut self) {
    panic_any("what the handler raised fails to drop");
  }
}

/// What a callback raises. Its drop panics as well.
struct Thrown;

impl Drop for Thrown {
  fn drop(&mut self) {
    panic_any("what the callback raised fails to drop");
  }
}

/// A log handler that counts the errors, and panics at each.
#[derive(Default)]
struct Loud(AtomicUsize);

impl EventSink for Loud {
  fn publish(&self, event: &dyn LogEvent) {
    assert!(event.level() != LogLevel::Error, "report {}", self.0.fetch_add(1, Ordering::SeqCst) + 1);
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// How a scheduler fails to stop. Either stands for the throw of Pekko's `close`.
#[derive(Clone, Copy)]
enum CloseFailure {
  Panic,
  Error,
}

/// A scheduler that runs nothing and fails to stop.
struct FailingScheduler(CloseFailure);

impl Scheduler for FailingScheduler {
  fn schedule_once(
    &self,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::SchedulerShutDown("runs nothing".into()))
  }

  fn schedule_with_fixed_delay(
    &self,
    _: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    _: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(interval, task, executor)
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    match self.0 {
      | CloseFailure::Panic => panic_any(Thrown),
      | CloseFailure::Error => Err(SchedulerCloseError::TimedOut { timeout: Duration::ZERO }),
    }
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

/// A boundary that notes the exits of the process, and whose close may fail.
#[derive(Default)]
struct Boundary {
  transport: ChannelBoundary,
  exits: Arc<Exits>,
  close_fails: bool,
}

#[derive(Default)]
struct Exits(Mutex<Vec<i32>>);

impl ProcessExit for Exits {
  fn exit(&self, exit_code: i32) {
    self.0.lock().unwrap().push(exit_code);
  }
}

impl ShardBoundary for Boundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.transport.monotonic_time()
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.transport.failure_catcher()
  }

  fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    Some(Arc::clone(&self.exits) as Arc<dyn ProcessExit>)
  }

  fn close(&self) {
    self.transport.close();
    if self.close_fails {
      panic_any(Thrown);
    }
  }
}

/// The callbacks that have run.
type Ran = Arc<Mutex<Vec<&'static str>>>;

/// A system with a loud log handler, and the callbacks "last", "fails" and
/// "first", which run in the other order.
fn loud_system(boundary: Boundary, setup: ActorSystemSetup) -> (ActorSystem, Arc<Loud>, Ran) {
  let (system, ran) = (ActorSystem::with_setup("FailedEnd", Arc::new(boundary), setup), Ran::default());
  let loud = Arc::new(Loud::default());
  system.set_event_sink(Arc::clone(&loud) as Arc<dyn EventSink>);
  for name in ["last", "fails", "first"] {
    let ran = Arc::clone(&ran);
    let callback = move || {
      ran.lock().unwrap().push(name);
      if name == "fails" {
        panic_any(Thrown);
      }
    };
    system.register_on_termination(callback).expect("a running system takes a callback");
  }
  (system, loud, ran)
}

fn with_failing_scheduler(failure: CloseFailure) -> ActorSystemSetup {
  ActorSystemSetup::empty()
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(SchedulerSetup::new(move |_, _, _| Arc::new(FailingScheduler(failure)) as Arc<dyn Scheduler>))
}

fn assert_all_ran(ran: &Ran) {
  assert_eq!(*ran.lock().unwrap(), ["first", "fails", "last"], "every callback runs, the last registered first");
}

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

#[test]
fn the_end_fails_with_the_panic_of_the_handler_and_the_other_callbacks_still_run() {
  let (mut system, loud, ran) = loud_system(Boundary::default(), ActorSystemSetup::empty());
  let future = system.terminate_and_run();
  let failure = future.result().expect("the system has ended").expect_err("the report of the callback failed");
  assert_eq!(failure.to_string(), "report 1");
  assert_all_ran(&ran);
  assert_eq!(loud.0.load(Ordering::SeqCst), 1);
  assert_eq!(future.try_await_result(limit()), Err(TerminationWaitError::Failed(failure.clone())));
  assert_eq!(system.close(), Err(TerminationWaitError::Failed(failure)), "a close returns the failure");
}

#[test]
fn a_scheduler_that_fails_to_stop_is_reported_last_and_decides() {
  for failure in [CloseFailure::Panic, CloseFailure::Error] {
    let (mut system, loud, ran) = loud_system(Boundary::default(), with_failing_scheduler(failure));
    let outcome = system.terminate_and_run().result().expect("the system has ended");
    assert_eq!(outcome.expect_err("both reports failed").to_string(), "report 2");
    assert_all_ran(&ran);
    assert_eq!(loud.0.load(Ordering::SeqCst), 2, "the handler gets each failure once");
  }
}

// The close of the boundary is an addition of fraktor. It fails like a
// termination callback (`docs/pekko-differences/635.yaml`).
#[test]
fn a_boundary_that_fails_to_close_is_reported_behind_the_callbacks() {
  let boundary = Boundary { close_fails: true, ..Boundary::default() };
  let (mut system, loud, ran) = loud_system(boundary, ActorSystemSetup::empty());
  let outcome = system.terminate_and_run().result().expect("the system has ended");
  assert_eq!(outcome.expect_err("both reports failed").to_string(), "report 2");
  assert_all_ran(&ran);
  assert_eq!(loud.0.load(Ordering::SeqCst), 2);
}

/// A log handler whose panic has a payload that panics as it drops.
struct Frail;

impl EventSink for Frail {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      panic_any(Raised);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

// Every failure but the last one drops while the system ends, and the last one
// drops with the future. None of them reaches the caller or ends the process.
#[test]
fn what_the_handler_raised_may_panic_as_it_drops() {
  let mut system = ActorSystem::with_setup(
    "FrailHandler",
    Arc::new(ChannelBoundary::new()),
    with_failing_scheduler(CloseFailure::Panic),
  );
  system.set_event_sink(Arc::new(Frail) as Arc<dyn EventSink>);
  for _ in 0..2 {
    system.register_on_termination(|| panic_any(Thrown)).expect("a running system takes a callback");
  }
  let future = system.terminate_and_run();
  let failure = future.result().expect("the system has ended").expect_err("each report failed");
  assert!(failure.cause().is::<Raised>(), "the failure holds what the handler raised");
  drop((system, future, failure));
}

#[test]
fn a_handler_without_a_report_lets_the_system_end_normally() {
  let mut system = ActorSystem::new("LoudButIdle", Arc::new(ChannelBoundary::new()));
  system.set_event_sink(Arc::new(Loud::default()) as Arc<dyn EventSink>);
  let end = system.terminate_and_run().result().expect("the system has ended").expect("nothing was reported");
  assert!(end.existence_confirmed());
  assert_eq!(system.close(), Ok(()));
}

#[test]
fn a_driver_of_the_system_gets_the_failure() {
  let (system, _, ran) = loud_system(Boundary::default(), ActorSystemSetup::empty());
  let mut driver = SystemDriver::attach(&system).expect("nobody else drives");
  let future = system.terminate();
  let end = (0..1_000).find_map(|_| match driver.step() {
    | DriveStep::Finished(end) => Some(end),
    | DriveStep::Ready | DriveStep::Idle(_) => None,
  });
  let failure = future.result().expect("the driver ends the system").expect_err("the report of the callback failed");
  assert_eq!(failure.to_string(), "report 1");
  assert_eq!(end, Some(DriveEnd::Failed(failure)));
  assert_all_ran(&ran);
}

/// Runs a coordinated shutdown that ends the system and then the process.
fn shut_down(recovers: bool) -> (Option<String>, Vec<i32>) {
  let mut config = CoordinatedShutdownConfig {
    terminate_actor_system: true,
    exit_process: true,
    exit_code: 17,
    ..CoordinatedShutdownConfig::default()
  };
  let phase = ShutdownPhaseConfig { recover: Some(recovers), ..ShutdownPhaseConfig::default() };
  config.phases.insert("actor-system-terminate".to_owned(), phase);
  let settings = CoordinatedShutdownSettings::try_from(config).expect("the phases are valid");
  let boundary = Boundary::default();
  let exits = Arc::clone(&boundary.exits);
  let (mut system, _, ran) = loud_system(boundary, ActorSystemSetup::empty().with_setup(settings));
  let shutdown = system.register_extension(&CoordinatedShutdownId).expect("the shutdown starts");
  let run = shutdown.run(UnknownReason);
  system.run_until_idle();
  assert_all_ran(&ran);
  let failure = run.result().expect("the run has ended").err();
  let failure =
    failure.map(|error| error.downcast_ref::<TerminationFailure>().expect("the failure of the end").to_string());
  let codes = exits.0.lock().unwrap().clone();
  (failure, codes)
}

// `whenTerminated.map { _ => exit; Done }` skips the exit and fails the task
// (`CoordinatedShutdown.scala:265-269`).
#[test]
fn a_shutdown_whose_system_fails_to_end_does_not_exit_the_process() {
  assert_eq!(shut_down(false), (Some("report 1".to_owned()), vec![]));
  assert_eq!(shut_down(true), (None, vec![]), "the phase recovers");
}
