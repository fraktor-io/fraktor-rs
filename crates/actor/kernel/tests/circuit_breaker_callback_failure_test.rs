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

//! User code that fails with `Err` under a circuit breaker, on a host that
//! catches no panic, as a `no_std` host is (`CircuitBreaker.scala:674`,
//! `:786`, `:806-808`, `:828-843`).

use std::any::Any;
use std::future::{pending, ready, Future, Pending};
use std::mem;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  config::CircuitBreakerSettings, error::CircuitBreakerError, CircuitBreaker, CircuitBreakerCall,
};
use fraktor_actor_port::{define_execution_host, Clock, ExecutionFailure, ExecutionHost, PanicPayload};

/// A host that catches nothing.
struct NoCatchHost;

impl ExecutionHost for NoCatchHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, _payload: PanicPayload) -> ! {
    panic!("a host that catches nothing has nothing to raise again")
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    0
  }
}

static HOST: NoCatchHost = NoCatchHost;

define_execution_host!(HOST);

const CALL_TIMEOUT: Duration = Duration::from_secs(1);
const RESET_TIMEOUT: Duration = Duration::from_secs(10);

struct NeverCancelled;

impl Cancellable for NeverCancelled {
  fn cancel(&self) -> bool {
    false
  }

  fn is_cancelled(&self) -> bool {
    false
  }
}

/// Keeps every task until the test runs the first one of a delay.
#[derive(Default)]
struct HeldScheduler(Mutex<Vec<(Duration, Arc<dyn SchedulerTask>)>>);

impl HeldScheduler {
  fn run_first(&self, delay: Duration) {
    let task = {
      let mut tasks = self.0.lock().unwrap();
      let index = tasks.iter().position(|(held, _)| *held == delay).expect("a task with the delay");
      tasks.remove(index).1
    };
    task.run();
  }
}

impl Scheduler for HeldScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.0.lock().unwrap().push((delay, task));
    Ok(Arc::new(NeverCancelled))
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod(String::from("one-shot only")))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod(String::from("one-shot only")))
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

struct StoppedClock;

impl Clock for StoppedClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

type Task = Box<dyn FnOnce() + Send>;

/// Queues its tasks and keeps the failures reported to it: the text, the type
/// name, and whether the cause is the callback's own [`ActorError`].
#[derive(Default)]
struct QueueingExecutor {
  tasks: Mutex<Vec<Task>>,
  reports: Mutex<Vec<(Option<String>, &'static str, bool)>>,
}

impl QueueingExecutor {
  fn run_all(&self) {
    let tasks = mem::take(&mut *self.tasks.lock().unwrap());
    tasks.into_iter().for_each(|task| task());
  }

  fn report_texts(&self) -> Vec<String> {
    self.reports.lock().unwrap().iter().filter_map(|(text, _, _)| text.clone()).collect()
  }
}

impl TaskExecutor for QueueingExecutor {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    self.tasks.lock().unwrap().push(task);
    Ok(())
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    let is_actor_error = cause.is_some_and(|cause| cause.is::<ActorError>());
    self.reports.lock().unwrap().push((message.map(String::from), cause_type, is_actor_error));
  }
}

struct Fixture {
  scheduler: Arc<HeldScheduler>,
  executor: Arc<QueueingExecutor>,
  breaker: CircuitBreaker,
}

fn fixture(max_failures: u32, call_timeout: Duration) -> Fixture {
  let scheduler = Arc::new(HeldScheduler::default());
  let executor = Arc::new(QueueingExecutor::default());
  let breaker = CircuitBreaker::new(
    Arc::clone(&scheduler) as Arc<dyn Scheduler>,
    Arc::clone(&executor) as Arc<dyn TaskExecutor>,
    CircuitBreakerSettings::new(max_failures, call_timeout, RESET_TIMEOUT),
    Arc::new(StoppedClock),
  );
  Fixture { scheduler, executor, breaker }
}

type NoFuture = Pending<Result<(), u8>>;

fn poll<T, E>(call: CircuitBreakerCall<T, E>) -> Poll<Result<T, CircuitBreakerError<E>>> {
  pin!(call).poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn a_body_that_fails_before_its_future_counts_when_the_call_is_made() {
  for call_timeout in [Duration::ZERO, CALL_TIMEOUT] {
    let Fixture { breaker, .. } = fixture(2, call_timeout);

    let first = breaker.call_with_circuit_breaker(|| Err::<NoFuture, _>(7));
    assert_eq!(breaker.current_failure_count(), 1, "the failure counts before the call is polled");
    assert_eq!(poll(first), Poll::Ready(Err(CircuitBreakerError::Failed(7))));
    drop(breaker.call_with_circuit_breaker(|| Err::<NoFuture, _>(8)));

    assert!(breaker.is_open(), "the second failure opens the breaker although nothing polled its call");
  }
}

#[test]
fn a_half_open_probe_that_fails_before_its_future_reopens_the_breaker() {
  let Fixture { scheduler, breaker, .. } = fixture(1, Duration::ZERO);
  breaker.fail();
  scheduler.run_first(RESET_TIMEOUT);
  assert!(breaker.is_half_open());

  drop(breaker.call_with_circuit_breaker(|| Err::<NoFuture, _>(7)));

  assert!(breaker.is_open(), "the probe settles without a poll, so it is not taken for good");
}

#[test]
fn a_body_that_fails_before_its_future_is_judged_and_reaches_the_failure_listeners() {
  let Fixture { executor, breaker, .. } = fixture(1, CALL_TIMEOUT);
  let failures = Arc::new(AtomicUsize::new(0));
  breaker.on_call_failure({
    let failures = Arc::clone(&failures);
    move |_| {
      failures.fetch_add(1, Ordering::SeqCst);
    }
  });

  let call = breaker.call_with_circuit_breaker_defining_failure(
    || Err::<NoFuture, _>(7),
    |outcome| *outcome != Err(CircuitBreakerError::Failed(7)),
  );
  executor.run_all();

  assert!(breaker.is_closed(), "the judgment makes the failure a success");
  assert_eq!(failures.load(Ordering::SeqCst), 1);
  assert_eq!(poll(call), Poll::Ready(Err(CircuitBreakerError::Failed(7))));
}

#[test]
fn a_judgment_that_returns_an_error_is_reported_and_counts_neither_way() {
  let Fixture { executor, breaker, .. } = fixture(2, CALL_TIMEOUT);
  breaker.fail();

  let failed = breaker.call_with_sync_circuit_breaker_defining_failure(
    || Err::<(), _>(7),
    |_| Err(ActorError::message("no verdict on the failure")),
  );
  assert_eq!(failed, Err(CircuitBreakerError::Failed(7)));
  assert_eq!(breaker.current_failure_count(), 1, "a counted failure would open the breaker");
  assert!(breaker.is_closed());

  let succeeded = breaker.call_with_circuit_breaker_defining_failure(
    || Ok(ready(Ok::<_, u8>("hi"))),
    |_| Err(ActorError::message("no verdict on the success")),
  );
  assert_eq!(poll(succeeded), Poll::Ready(Ok("hi")));
  assert_eq!(breaker.current_failure_count(), 1, "a counted success would reset the count");
  assert_eq!(executor.report_texts(), ["no verdict on the failure", "no verdict on the success"]);
}

#[test]
fn a_judgment_of_a_timeout_that_returns_an_error_leaves_the_timer_to_go_on() {
  let Fixture { scheduler, executor, breaker } = fixture(1, CALL_TIMEOUT);
  let timeouts = Arc::new(AtomicUsize::new(0));
  breaker.on_call_timeout({
    let timeouts = Arc::clone(&timeouts);
    move |_| {
      timeouts.fetch_add(1, Ordering::SeqCst);
    }
  });
  let mut call = pin!(breaker.call_with_circuit_breaker_defining_failure(
    || Ok(pending::<Result<(), ()>>()),
    |_| Err(ActorError::message("no verdict")),
  ));
  let mut context = Context::from_waker(Waker::noop());
  assert!(call.as_mut().poll(&mut context).is_pending());

  scheduler.run_first(CALL_TIMEOUT);
  executor.run_all();

  assert_eq!(executor.report_texts(), ["no verdict"]);
  assert_eq!(timeouts.load(Ordering::SeqCst), 1);
  assert!(breaker.is_closed());
  assert!(matches!(call.as_mut().poll(&mut context), Poll::Ready(Err(error)) if error.is_timeout()));
}

#[test]
fn every_listener_that_returns_an_error_is_reported_and_the_breaker_goes_on() {
  let fail = |text: &'static str| move || Err::<(), _>(ActorError::message(text));
  let fail_call = |text: &'static str| move |_: Duration| Err::<(), _>(ActorError::message(text));
  let Fixture { scheduler, executor, breaker } = fixture(1, CALL_TIMEOUT);
  let opened = Arc::new(AtomicUsize::new(0));
  breaker
    .on_open(fail("open"))
    .on_open({
      let opened = Arc::clone(&opened);
      move || {
        opened.fetch_add(1, Ordering::SeqCst);
      }
    })
    .on_half_open(fail("half-open"))
    .on_close(fail("close"))
    .on_call_success(fail_call("success"))
    .on_call_failure(fail_call("failure"))
    .on_call_timeout(fail_call("timeout"))
    .on_call_breaker_open(fail("refused"));
  let step = |expected: &[&str]| {
    executor.run_all();
    assert_eq!(executor.report_texts(), expected);
    executor.reports.lock().unwrap().clear();
  };

  assert_eq!(breaker.call_with_sync_circuit_breaker(|| Err::<(), _>(7)), Err(CircuitBreakerError::Failed(7)));
  step(&["open", "failure"]);
  assert_eq!(opened.load(Ordering::SeqCst), 1, "the listener after the failed one runs");
  assert!(breaker.call_with_sync_circuit_breaker(|| Ok::<_, u8>(())).is_err());
  step(&["refused"]);
  scheduler.0.lock().unwrap().retain(|(delay, _)| *delay == RESET_TIMEOUT);
  scheduler.run_first(RESET_TIMEOUT);
  step(&["half-open"]);
  assert_eq!(breaker.call_with_sync_circuit_breaker(|| Ok::<_, u8>(1)), Ok(1));
  step(&["success", "close"]);
  assert!(breaker.is_closed());

  scheduler.0.lock().unwrap().clear();
  let _call = breaker.call_with_circuit_breaker(|| Ok(pending::<Result<(), u8>>()));
  scheduler.run_first(CALL_TIMEOUT);
  step(&["open", "timeout"]);
  assert_eq!(opened.load(Ordering::SeqCst), 2);
}

#[test]
fn a_reported_listener_failure_carries_its_cause() {
  let Fixture { executor, breaker, .. } = fixture(1, Duration::ZERO);
  breaker.on_open(|| "one".parse::<u8>().map(drop).map_err(ActorError::from));
  breaker.fail();
  executor.run_all();

  let reports = executor.reports.lock().unwrap();
  let [(Some(text), cause_type, true)] = reports.as_slice() else {
    panic!("expected one report with the callback's error, got {reports:?}");
  };
  assert_eq!((text.as_str(), *cause_type), ("invalid digit found in string", "core::num::error::ParseIntError"));
}

#[test]
fn a_queued_listener_does_not_keep_its_executor_alive() {
  let Fixture { executor, breaker, .. } = fixture(1, Duration::ZERO);
  breaker.on_open(|| Err::<(), _>(ActorError::message("open")));
  breaker.fail();
  let weak = Arc::downgrade(&executor);

  drop((executor, breaker));

  assert!(weak.upgrade().is_none(), "the queue holds the listener, and the listener holds no executor");
}
