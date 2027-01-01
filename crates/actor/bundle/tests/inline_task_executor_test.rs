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

//! A failure of a task of an [`InlineTaskExecutor`] stays in the executor.
//!
//! The executor plays the part of `ExecutionContext.parasitic`. That one runs a task on the thread
//! of the caller, and passes what the task throws to its own reporter, so `execute` returns. Only a
//! throw of the reporter reaches the caller. Neither the scheduler nor the circuit breaker of Pekko
//! catches anything around `execute` (`LightArrayRevolverScheduler.scala:223-227`,
//! `CircuitBreaker.scala:674-720,786-795`).

use std::fmt;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{config::CircuitBreakerSettings, CircuitBreaker};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use crate::support::SteppedScheduler;

const PERIOD: Duration = Duration::from_millis(10);
const LIMIT: Duration = Duration::from_secs(5);
const RESET: Duration = Duration::from_secs(10);

fn inline() -> Arc<dyn TaskExecutor> {
  Arc::new(InlineTaskExecutor::new())
}

type Booked = Result<Arc<dyn Cancellable>, ScheduleError>;
type Book = fn(&dyn Scheduler, Arc<dyn SchedulerTask>) -> Booked;

/// Without a delay the scheduler hands the task over before it returns.
#[test]
fn a_task_without_a_delay_that_panics_leaves_its_scheduler_alone() {
  let mut system = ActorSystem::new("InlinePanic", Arc::new(ChannelBoundary::new()));
  let scheduler = system.scheduler();
  let ways: [(&str, Book); 3] = [
    ("once", |scheduler, task| scheduler.schedule_once(Duration::ZERO, task, inline())),
    ("fixed delay", |scheduler, task| scheduler.schedule_with_fixed_delay(Duration::ZERO, PERIOD, task, inline())),
    ("fixed rate", |scheduler, task| scheduler.schedule_at_fixed_rate(Duration::ZERO, PERIOD, task, inline())),
  ];
  for (way, book) in ways {
    let rounds = Arc::<AtomicUsize>::default();
    let counted = Arc::clone(&rounds);
    let task = FnSchedulerTask::new(move || {
      counted.fetch_add(1, Ordering::SeqCst);
      panic!("the task failed");
    });

    let booked = panic::catch_unwind(AssertUnwindSafe(|| book(&*scheduler, Arc::new(task))));

    assert!(matches!(booked, Ok(Ok(_))), "{way}: the failure stays in the executor");
    let (runs, ran) = channel();
    let runs = Mutex::new(runs);
    let behind = FnSchedulerTask::new(move || runs.lock().unwrap().send(()).unwrap());
    drop(scheduler.schedule_once(2 * PERIOD, Arc::new(behind), inline()).expect("the scheduler is open"));
    ran.recv_timeout(TestTimeFactor::from_env().dilated(LIMIT)).expect("the scheduler goes on");
    assert_eq!(rounds.load(Ordering::SeqCst), 1, "{way}: no round follows one that failed");
  }
  system.terminate_and_run();
}

fn breaker() -> (CircuitBreaker, Arc<SteppedScheduler>) {
  let scheduler = SteppedScheduler::new();
  let settings = CircuitBreakerSettings::new(1, Duration::ZERO, RESET);
  (CircuitBreaker::new(scheduler.clone(), inline(), settings, scheduler.clone()), scheduler)
}

fn fails() -> Result<(), ActorError> {
  panic!("the listener failed")
}

fn counts(heard: &Arc<AtomicUsize>) -> impl Fn() + Send + Sync + 'static {
  let heard = Arc::clone(heard);
  move || {
    heard.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn a_listener_that_panics_leaves_the_caller_and_the_next_listener_alone() {
  let (breaker, scheduler) = breaker();
  let heard = Arc::<AtomicUsize>::default();
  breaker.on_open(fails).on_open(counts(&heard));
  breaker.on_call_breaker_open(fails).on_call_breaker_open(counts(&heard));
  breaker.on_half_open(fails).on_half_open(counts(&heard));
  breaker.on_close(fails).on_close(counts(&heard));
  let heard = || heard.swap(0, Ordering::SeqCst);

  assert_eq!((breaker.fail(), heard()), (Ok(()), 1), "the breaker opens");
  let refused = breaker.call_with_sync_circuit_breaker(|| Ok::<_, u8>(()));
  assert!(refused.is_err_and(|error| error.as_open().is_some()), "the breaker refuses the call");
  assert_eq!(heard(), 1, "the breaker refuses the call");
  scheduler.advance_until(RESET);
  assert_eq!((breaker.is_half_open(), heard()), (true, 1), "the breaker tries again");
  assert_eq!((breaker.succeed(), heard()), (Ok(()), 1), "the breaker closes");
}

#[derive(Debug)]
struct ThrowingText;

impl fmt::Display for ThrowingText {
  fn fmt(&self, _formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    panic!("the reporter failed")
  }
}

/// The reporter of `parasitic` asks the failure for its text, and nobody catches what that throws.
#[test]
fn a_failure_that_the_executor_cannot_report_reaches_the_caller() {
  let (breaker, _scheduler) = breaker();
  breaker.on_open(|| Err::<(), _>(ActorError::custom(ThrowingText)));

  let told = panic::catch_unwind(AssertUnwindSafe(|| breaker.fail())).expect_err("the panic of the report");

  assert_eq!(told.downcast_ref(), Some(&"the reporter failed"));
  assert!(breaker.is_open(), "the breaker opens all the same");
}
