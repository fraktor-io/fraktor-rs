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

//! An execution host that panics while the system makes the report of a failed
//! end (#3999).
//!
//! A log event reads the clock and the thread of the host as it is made. Pekko
//! makes the event in `reportFailure` (`AbstractDispatcher.scala:220-224`), so
//! whatever throws there fails the future of the `andThen`, and so
//! `whenTerminated` (`ActorSystem.scala:1335-1363`).

use std::any::type_name_of_val;
use std::cell::Cell;
use std::panic::{catch_unwind, panic_any, resume_unwind, AssertUnwindSafe};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::actor_system::termination::TerminationFuture;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_port::scheduler::SchedulerCloseError;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload};

const HOST_FAILURE: &str = "the host cannot name the thread";
const CLOSE_FAILURE: &str = "the boundary fails to close";

thread_local! {
  /// Whether the host panics the next time it is asked for the name of this thread.
  static FAILS_NEXT: Cell<bool> = const { Cell::new(false) };
}

struct Host;

impl ExecutionHost for Host {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    0
  }

  fn current_thread_name(&self) -> Option<String> {
    assert!(!FAILS_NEXT.take(), "{HOST_FAILURE}");
    None
  }
}

define_execution_host!(Host);

/// What a callback or the scheduler raises. Its drop panics, so it ends the
/// process when it drops beside another panic.
struct Thrown;

impl Drop for Thrown {
  fn drop(&mut self) {
    panic_any("what was thrown fails to drop");
  }
}

/// How the scheduler fails to stop. Either stands for the throw of Pekko's `close`.
#[derive(Clone, Copy)]
enum Failure {
  Panic,
  Error,
}

/// Fails, and lets the host fail at the report of it.
fn fail_twice(failure: Failure) -> Result<(), SchedulerCloseError> {
  FAILS_NEXT.set(true);
  match failure {
    | Failure::Panic => panic_any(Thrown),
    | Failure::Error => Err(SchedulerCloseError::TimedOut { timeout: Duration::ZERO }),
  }
}

/// A scheduler that runs nothing and fails to stop.
struct FailingScheduler(Failure);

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
    fail_twice(self.0)
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

struct Catcher;

impl FailureCatcher for Catcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    match catch_unwind(AssertUnwindSafe(body)) {
      | Ok(()) => RunOutcome::Completed,
      | Err(payload) => RunOutcome::Failed {
        message: payload.downcast_ref::<String>().cloned(),
        cause_type: type_name_of_val(&*payload),
        payload: Some(payload),
      },
    }
  }
}

/// A boundary that catches, or one that fails to close and lets that out.
struct Boundary {
  catches: bool,
}

impl ShardBoundary for Boundary {
  fn close(&self) {
    if !self.catches {
      panic_any(CLOSE_FAILURE);
    }
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.catches.then(|| Arc::new(Catcher) as Arc<dyn FailureCatcher>)
  }

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

fn with_failing_scheduler(failure: Failure) -> ActorSystemSetup {
  ActorSystemSetup::empty()
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(SchedulerSetup::new(move |_, _, _| Arc::new(FailingScheduler(failure)) as Arc<dyn Scheduler>))
}

/// What the end behind `future` failed with.
fn failure_of(future: &TerminationFuture) -> String {
  let outcome = future.result().expect("the system has ended");
  outcome.expect_err("the report of the end failed").to_string()
}

#[test]
fn a_host_that_fails_at_the_report_of_the_scheduler_fails_the_end_and_not_the_caller() {
  for failure in [Failure::Panic, Failure::Error] {
    let boundary = Arc::new(Boundary { catches: true });
    let mut system = ActorSystem::with_setup("HostFails", boundary, with_failing_scheduler(failure));
    let future = system.when_terminated();
    let returned = catch_unwind(AssertUnwindSafe(|| drop(system.terminate_and_run())));
    assert!(returned.is_ok(), "the failure of the host stays inside");
    assert_eq!(failure_of(&future), HOST_FAILURE);
  }
}

/// The scheduler closes while the panic of the boundary unwinds, where a second
/// panic that gets out ends the process.
#[test]
fn a_host_that_fails_while_the_caller_unwinds_does_not_end_the_process() {
  let boundary = Arc::new(Boundary { catches: false });
  let mut system = ActorSystem::with_setup("HostFailsInUnwind", boundary, with_failing_scheduler(Failure::Panic));
  let future = system.when_terminated();
  let raised = catch_unwind(AssertUnwindSafe(|| drop(system.terminate_and_run()))).expect_err("nothing catches");
  assert_eq!(raised.downcast_ref::<&str>(), Some(&CLOSE_FAILURE), "the caller gets the first panic");
  assert_eq!(failure_of(&future), HOST_FAILURE);
}

#[test]
fn a_host_that_fails_at_the_report_of_a_callback_fails_the_end_and_the_other_callbacks_still_run() {
  let mut system = ActorSystem::new("HostFailsAtCallback", Arc::new(Boundary { catches: true }));
  let future = system.when_terminated();
  let ran = Arc::new(Mutex::new(Vec::new()));
  for name in ["last", "fails", "first"] {
    let ran = Arc::clone(&ran);
    let callback = move || {
      ran.lock().unwrap().push(name);
      if name == "fails" {
        fail_twice(Failure::Panic).expect("it panics");
      }
    };
    system.register_on_termination(callback).expect("a running system takes a callback");
  }
  let returned = catch_unwind(AssertUnwindSafe(|| drop(system.terminate_and_run())));
  assert!(returned.is_ok(), "the failure of the host stays inside");
  assert_eq!(*ran.lock().unwrap(), ["first", "fails", "last"]);
  assert_eq!(failure_of(&future), HOST_FAILURE);
}
