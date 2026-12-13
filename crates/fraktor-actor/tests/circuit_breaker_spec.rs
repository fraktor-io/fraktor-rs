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

//! Ported from Pekko's `org.apache.pekko.pattern.CircuitBreakerSpec` (v2.0.0,
//! `actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala`).
//!
//! Pekko waits on latches for listeners that run on the dispatcher and on the
//! wall clock for its timers. Here the listeners run inline and the timers run
//! on a stepped scheduler, so a latch is a counter read at once and a wait is
//! a step of the scheduler's clock. Each body takes one tick of that clock, so
//! the elapsed times the listeners report are above zero as in Pekko.

mod support {
  mod circuit_breaker_identified_cases;
  mod stepped_scheduler;
  mod stepped_scheduler_advance;

  pub(super) use circuit_breaker_identified_cases::identified_cases;
  pub(super) use stepped_scheduler::SteppedScheduler;
}

use std::collections::VecDeque;
use std::future::{ready, Future, Ready};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::Duration;

// Links the std execution host the kernel's locks name their callers with.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::scheduler::{InlineTaskExecutor, Scheduler, TaskExecutor};
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  CircuitBreaker, CircuitBreakerCall, CircuitBreakerError, CircuitBreakerSettings,
};
use fraktor_actor_port::Clock;
use support::{identified_cases, SteppedScheduler};

const TICK: Duration = Duration::from_millis(1);
const SHORT_CALL_TIMEOUT: Duration = Duration::from_millis(50);
const SHORT_RESET_TIMEOUT: Duration = Duration::from_millis(50);
const LONG_RESET_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq, Eq)]
struct TestException;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProbeMessage {
  Success(Duration),
  Failure(Duration),
  Timeout(Duration),
}

type Outcome<T> = Result<T, CircuitBreakerError<TestException>>;

/// Pekko's `CircuitBreakerSpec.Breaker`: the breaker with a latch per
/// listener and a probe that receives the elapsed times.
struct Breaker {
  scheduler: Arc<SteppedScheduler>,
  instance: CircuitBreaker,
  half_open_latch: Arc<AtomicUsize>,
  open_latch: Arc<AtomicUsize>,
  closed_latch: Arc<AtomicUsize>,
  call_success_latch: Arc<AtomicUsize>,
  call_failure_latch: Arc<AtomicUsize>,
  call_timeout_latch: Arc<AtomicUsize>,
  call_breaker_open_latch: Arc<AtomicUsize>,
  probe: Arc<Mutex<VecDeque<ProbeMessage>>>,
}

fn counter(latch: &Arc<AtomicUsize>) -> impl Fn() + Send + Sync + 'static {
  let latch = Arc::clone(latch);
  move || {
    latch.fetch_add(1, Ordering::SeqCst);
  }
}

fn reporter(
  latch: &Arc<AtomicUsize>,
  probe: &Arc<Mutex<VecDeque<ProbeMessage>>>,
  message: fn(Duration) -> ProbeMessage,
) -> impl Fn(Duration) + Send + Sync + 'static {
  let latch = Arc::clone(latch);
  let probe = Arc::clone(probe);
  move |elapsed| {
    probe.lock().unwrap().push_back(message(elapsed));
    latch.fetch_add(1, Ordering::SeqCst);
  }
}

impl Breaker {
  fn new(settings: CircuitBreakerSettings) -> Self {
    let scheduler = SteppedScheduler::new();
    let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
    let instance = CircuitBreaker::new(
      Arc::clone(&scheduler) as Arc<dyn Scheduler>,
      executor,
      settings,
      Arc::clone(&scheduler) as Arc<dyn Clock>,
    );
    let breaker = Self {
      scheduler,
      instance,
      half_open_latch: Arc::default(),
      open_latch: Arc::default(),
      closed_latch: Arc::default(),
      call_success_latch: Arc::default(),
      call_failure_latch: Arc::default(),
      call_timeout_latch: Arc::default(),
      call_breaker_open_latch: Arc::default(),
      probe: Arc::default(),
    };
    breaker
      .instance
      .on_close(counter(&breaker.closed_latch))
      .on_half_open(counter(&breaker.half_open_latch))
      .on_open(counter(&breaker.open_latch))
      .on_call_success(reporter(&breaker.call_success_latch, &breaker.probe, ProbeMessage::Success))
      .on_call_failure(reporter(&breaker.call_failure_latch, &breaker.probe, ProbeMessage::Failure))
      .on_call_timeout(reporter(&breaker.call_timeout_latch, &breaker.probe, ProbeMessage::Timeout))
      .on_call_breaker_open(counter(&breaker.call_breaker_open_latch));
    breaker
  }

  fn cb(&self) -> &CircuitBreaker {
    &self.instance
  }

  /// Moves the clock by `amount`, running the timers that come due.
  fn advance(&self, amount: Duration) {
    self.scheduler.advance_until(self.scheduler.monotonic() + amount);
  }

  fn throw_exception<T>(&self) -> Result<T, TestException> {
    self.advance(TICK);
    Err(TestException)
  }

  fn say_hi(&self) -> &'static str {
    self.advance(TICK);
    "hi"
  }

  /// Pekko's `Future(throwException)`.
  fn async_throw<T>(&self) -> Ready<Result<T, TestException>> {
    ready(self.throw_exception())
  }

  /// Pekko's `Future(sayHi)`.
  fn async_say_hi(&self) -> Ready<Result<&'static str, TestException>> {
    ready(Ok(self.say_hi()))
  }

  /// Pekko's `Future(Thread.sleep(duration))`: a body that ends once the clock
  /// has moved `duration` past the call.
  fn async_sleep(&self, duration: Duration) -> Sleep {
    Sleep { scheduler: Arc::clone(&self.scheduler), deadline: self.scheduler.monotonic() + duration }
  }

  fn expect_msg(&self) -> ProbeMessage {
    self.probe.lock().unwrap().pop_front().expect("a message on the probe")
  }
}

/// A body that ends when the stepped clock reaches its deadline.
struct Sleep {
  scheduler: Arc<SteppedScheduler>,
  deadline: Duration,
}

impl Future for Sleep {
  type Output = Result<(), TestException>;

  fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Self::Output> {
    if self.scheduler.monotonic() >= self.deadline {
      Poll::Ready(Ok(()))
    } else {
      Poll::Pending
    }
  }
}

fn check_latch(latch: &AtomicUsize) {
  assert!(latch.load(Ordering::SeqCst) > 0, "the latch was counted down");
}

fn reset_latch(latch: &AtomicUsize) {
  latch.store(0, Ordering::SeqCst);
}

fn poll<T>(call: &mut Pin<Box<CircuitBreakerCall<T, TestException>>>) -> Poll<Outcome<T>> {
  call.as_mut().poll(&mut Context::from_waker(Waker::noop()))
}

/// Pekko's `Await.result` on a call whose body has ended.
fn await_result<T>(call: CircuitBreakerCall<T, TestException>) -> Outcome<T> {
  match poll(&mut Box::pin(call)) {
    | Poll::Ready(outcome) => outcome,
    | Poll::Pending => panic!("the call has not ended"),
  }
}

fn is_test_exception<T>(outcome: &Outcome<T>) -> bool {
  matches!(outcome, Err(CircuitBreakerError::Failed(TestException)))
}

fn is_open_exception<T>(outcome: &Outcome<T>) -> bool {
  matches!(outcome, Err(CircuitBreakerError::Open(_)))
}

fn is_timeout<T>(outcome: &Outcome<T>) -> bool {
  outcome.as_ref().err().is_some_and(CircuitBreakerError::is_timeout)
}

fn remaining<T>(outcome: &Outcome<T>) -> Duration {
  match outcome {
    | Err(CircuitBreakerError::Open(open)) => open.remaining_duration(),
    | _ => panic!("expected CircuitBreakerOpenException"),
  }
}

fn assert_between(value: Duration, upper: Duration) {
  assert!(value > Duration::ZERO && value < upper, "{value:?} is above zero and below {upper:?}");
}

fn even_number_is_failure(result: &Outcome<i32>) -> bool {
  match result {
    | Ok(number) => number % 2 == 0,
    | Err(_) => true,
  }
}

fn multi_failure_cb() -> Breaker {
  Breaker::new(CircuitBreakerSettings::new(5, Duration::from_millis(200), Duration::from_millis(500)))
}

fn non_one_factor_cb() -> Breaker {
  let settings = CircuitBreakerSettings::new(1, Duration::from_millis(2000), Duration::from_millis(1000))
    .with_max_reset_timeout(Duration::from_secs(24 * 60 * 60))
    .with_exponential_backoff_factor(5.0)
    .with_random_factor(0.0);
  Breaker::new(settings)
}

fn short_call_timeout_cb() -> Breaker {
  Breaker::new(CircuitBreakerSettings::new(1, SHORT_CALL_TIMEOUT, Duration::from_millis(500)))
}

fn short_reset_timeout_cb() -> Breaker {
  Breaker::new(CircuitBreakerSettings::new(1, Duration::from_millis(1000), SHORT_RESET_TIMEOUT))
}

fn long_call_timeout_cb() -> Breaker {
  Breaker::new(CircuitBreakerSettings::new(1, Duration::from_secs(5), Duration::from_millis(500)))
}

fn long_reset_timeout_cb() -> Breaker {
  Breaker::new(CircuitBreakerSettings::new(1, Duration::from_millis(100), LONG_RESET_TIMEOUT))
}

/// Waits until the reset timer the breaker scheduled with `reset_timeout`
/// when it opened has run (Pekko's `Open._enter`, `CircuitBreaker.scala:1052-1057`).
fn wait_for_reset(breaker: &Breaker, reset_timeout: Duration) {
  let (reset, _) = breaker
    .scheduler
    .scheduled()
    .into_iter()
    .rev()
    .find(|(_, delay)| *delay == reset_timeout)
    .expect("opening schedules the reset with the reset timeout");
  assert!(breaker.scheduler.is_pending(reset), "the reset waits while the breaker is open");
  breaker.scheduler.advance_until(breaker.scheduler.deadline(reset));
  assert!(!breaker.scheduler.is_pending(reset));
}

/// Opens `breaker` with a failing synchronous call and waits for half-open.
fn sync_half_open(breaker: &Breaker, reset_timeout: Duration) {
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<()>())));
  wait_for_reset(breaker, reset_timeout);
  check_latch(&breaker.half_open_latch);
}

/// Opens `breaker` with a failing asynchronous call and waits for half-open.
fn async_half_open(breaker: &Breaker, reset_timeout: Duration) {
  let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()));
  wait_for_reset(breaker, reset_timeout);
  check_latch(&breaker.half_open_latch);
}

// --- "A synchronous circuit breaker that is open" ---

// "throw exceptions when called before reset timeout"
#[test]
fn sync_open_throws_exceptions_when_called_before_reset_timeout() {
  let breaker = long_reset_timeout_cb();
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<()>())));
  check_latch(&breaker.open_latch);
  let e = breaker.cb().call_with_sync_circuit_breaker(|| Ok::<_, TestException>(breaker.say_hi()));
  assert!(remaining(&e) > Duration::ZERO);
  assert!(remaining(&e) <= LONG_RESET_TIMEOUT);
}

// "transition to half-open on reset timeout"
#[test]
fn sync_open_transitions_to_half_open_on_reset_timeout() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
}

// "still be in open state after calling success method"
#[test]
fn sync_open_stays_open_after_calling_success_method() {
  let breaker = long_reset_timeout_cb();
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<()>())));
  check_latch(&breaker.open_latch);
  breaker.cb().succeed();
  assert!(breaker.cb().is_open());
}

// "still be in open state after calling fail method"
#[test]
fn sync_open_stays_open_after_calling_fail_method() {
  let breaker = long_reset_timeout_cb();
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<()>())));
  check_latch(&breaker.open_latch);
  breaker.cb().fail();
  assert!(breaker.cb().is_open());
}

// "invoke onHalfOpen during transition to half-open state"
#[test]
fn sync_open_invokes_on_half_open_during_transition_to_half_open() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
}

// "invoke onCallBreakerOpen when called before reset timeout"
#[test]
fn sync_open_invokes_on_call_breaker_open_when_called_before_reset_timeout() {
  let breaker = long_reset_timeout_cb();
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<()>())));
  check_latch(&breaker.open_latch);
  assert!(is_open_exception(&breaker.cb().call_with_sync_circuit_breaker(|| Ok::<_, TestException>(breaker.say_hi()))));
  check_latch(&breaker.call_breaker_open_latch);
}

// "invoke onCallFailure when call results in exception"
#[test]
fn sync_open_invokes_on_call_failure_when_call_results_in_exception() {
  let breaker = long_reset_timeout_cb();
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<()>())));
  check_latch(&breaker.call_failure_latch);
  match breaker.expect_msg() {
    | ProbeMessage::Failure(value) => assert_between(value, LONG_RESET_TIMEOUT),
    | other => panic!("expected CBFailure, got {other:?}"),
  }
}

// --- "A synchronous circuit breaker that is half-open" ---

// "pass through next call and close on success"
#[test]
fn sync_half_open_passes_through_next_call_and_closes_on_success() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
  assert_eq!(breaker.cb().call_with_sync_circuit_breaker(|| Ok::<_, TestException>(breaker.say_hi())), Ok("hi"));
  check_latch(&breaker.closed_latch);
}

// "pass through next call and close on exception when exception is defined as call succeeded"
#[test]
fn sync_half_open_closes_on_exception_defined_as_call_succeeded() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
  let all_return_is_success = |_: &Outcome<String>| false;
  let outcome =
    breaker.cb().call_with_sync_circuit_breaker_defining_failure(|| breaker.throw_exception(), all_return_is_success);
  assert!(is_test_exception(&outcome));
  check_latch(&breaker.closed_latch);
}

// "open on exception in call"
#[test]
fn sync_half_open_opens_on_exception_in_call() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
  reset_latch(&breaker.open_latch);
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<()>())));
  check_latch(&breaker.open_latch);
}

// "open on even number when even number is defined as failure"
#[test]
fn sync_half_open_opens_on_even_number_defined_as_failure() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
  reset_latch(&breaker.open_latch);
  let outcome = breaker.cb().call_with_sync_circuit_breaker_defining_failure(|| Ok(2), even_number_is_failure);
  assert_eq!(outcome, Ok(2));
  check_latch(&breaker.open_latch);
}

// "open on calling fail method"
#[test]
fn sync_half_open_opens_on_calling_fail_method() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
  reset_latch(&breaker.open_latch);
  breaker.cb().fail();
  check_latch(&breaker.open_latch);
}

// "close on calling success method"
#[test]
fn sync_half_open_closes_on_calling_success_method() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
  breaker.cb().succeed();
  check_latch(&breaker.closed_latch);
}

// "pass through next call and invoke onCallSuccess on success"
#[test]
fn sync_half_open_invokes_on_call_success_on_success() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
  assert!(matches!(breaker.expect_msg(), ProbeMessage::Failure(_)));
  assert_eq!(breaker.cb().call_with_sync_circuit_breaker(|| Ok::<_, TestException>(breaker.say_hi())), Ok("hi"));
  check_latch(&breaker.call_success_latch);
  match breaker.expect_msg() {
    | ProbeMessage::Success(value) => assert_between(value, SHORT_RESET_TIMEOUT),
    | other => panic!("expected CBSuccess, got {other:?}"),
  }
}

// "pass through next call and invoke onCallFailure on failure"
#[test]
fn sync_half_open_invokes_on_call_failure_on_failure() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
  check_latch(&breaker.call_failure_latch);
  reset_latch(&breaker.call_failure_latch);
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<()>())));
  check_latch(&breaker.call_failure_latch);
  assert!(matches!(breaker.expect_msg(), ProbeMessage::Failure(_)));
  match breaker.expect_msg() {
    | ProbeMessage::Failure(value) => assert_between(value, SHORT_RESET_TIMEOUT),
    | other => panic!("expected CBFailure, got {other:?}"),
  }
}

// "pass through next call and invoke onCallTimeout on timeout"
#[test]
fn sync_half_open_invokes_on_call_timeout_on_timeout() {
  let breaker = short_call_timeout_cb();
  sync_half_open(&breaker, Duration::from_millis(500));
  let outcome = breaker.cb().call_with_sync_circuit_breaker(|| {
    breaker.advance(Duration::from_millis(200));
    Ok::<_, TestException>(())
  });
  assert!(is_timeout(&outcome));
  check_latch(&breaker.call_timeout_latch);
  assert!(matches!(breaker.expect_msg(), ProbeMessage::Failure(_)));
  match breaker.expect_msg() {
    | ProbeMessage::Timeout(value) => assert_between(value, SHORT_CALL_TIMEOUT * 2),
    | other => panic!("expected CBTimeout, got {other:?}"),
  }
}

// "pass through next call and invoke onCallBreakerOpen while executing other"
#[test]
fn sync_half_open_invokes_on_call_breaker_open_while_executing_other() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
  let mut probe = Box::pin(breaker.cb().call_with_circuit_breaker(|| breaker.async_sleep(Duration::from_millis(250))));
  assert!(poll(&mut probe).is_pending());
  assert!(is_open_exception(&breaker.cb().call_with_sync_circuit_breaker(|| Ok::<_, TestException>(breaker.say_hi()))));
  check_latch(&breaker.call_breaker_open_latch);
}

// "pass through next call and invoke onCallSuccess after transition to open state"
#[test]
fn sync_half_open_invokes_on_call_success_after_transition_to_open_state() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
  let outcome = breaker.cb().call_with_sync_circuit_breaker(|| Ok::<_, TestException>(breaker.async_say_hi()));
  assert!(outcome.is_ok());
  check_latch(&breaker.call_success_latch);
}

// --- "A synchronous circuit breaker that is closed" ---

// "allow calls through"
#[test]
fn sync_closed_allows_calls_through() {
  let breaker = long_call_timeout_cb();
  assert_eq!(breaker.cb().call_with_sync_circuit_breaker(|| Ok::<_, TestException>(breaker.say_hi())), Ok("hi"));
}

// "increment failure count on failure"
#[test]
fn sync_closed_increments_failure_count_on_failure() {
  let breaker = long_call_timeout_cb();
  assert_eq!(breaker.cb().current_failure_count(), 0);
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<()>())));
  check_latch(&breaker.open_latch);
  assert_eq!(breaker.cb().current_failure_count(), 1);
}

// "increment failure count on even number when even number is considered failure"
#[test]
fn sync_closed_increments_failure_count_on_even_number_considered_failure() {
  let breaker = long_call_timeout_cb();
  assert_eq!(breaker.cb().current_failure_count(), 0);
  let result = breaker.cb().call_with_sync_circuit_breaker_defining_failure(|| Ok(2), even_number_is_failure);
  check_latch(&breaker.open_latch);
  assert_eq!(breaker.cb().current_failure_count(), 1);
  assert_eq!(result, Ok(2));
}

// "increment failure count on fail method"
#[test]
fn sync_closed_increments_failure_count_on_fail_method() {
  let breaker = long_call_timeout_cb();
  assert_eq!(breaker.cb().current_failure_count(), 0);
  breaker.cb().fail();
  check_latch(&breaker.open_latch);
  assert_eq!(breaker.cb().current_failure_count(), 1);
}

// "reset failure count after success"
#[test]
fn sync_closed_resets_failure_count_after_success() {
  let breaker = multi_failure_cb();
  assert_eq!(breaker.cb().current_failure_count(), 0);
  let caller = thread::current().id();
  let outcome = breaker.cb().call_with_sync_circuit_breaker(|| {
    if thread::current().id() == caller {
      breaker.throw_exception()
    } else {
      Ok("fail")
    }
  });
  assert!(is_test_exception(&outcome), "the body runs on the calling thread");
  assert_eq!(breaker.cb().current_failure_count(), 1);
  assert_eq!(breaker.cb().call_with_sync_circuit_breaker(|| Ok::<_, TestException>(breaker.say_hi())), Ok("hi"));
  assert_eq!(breaker.cb().current_failure_count(), 0);
}

// "reset failure count after exception in call when exception is defined as Success"
#[test]
fn sync_closed_resets_failure_count_after_exception_defined_as_success() {
  let breaker = multi_failure_cb();
  assert_eq!(breaker.cb().current_failure_count(), 0);
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<String>())));
  assert_eq!(breaker.cb().current_failure_count(), 1);
  let harmless_exception_as_success = |result: &Outcome<String>| match result {
    | Ok(_) => false,
    | Err(error) => error.as_failed() != Some(&TestException),
  };
  let outcome = breaker
    .cb()
    .call_with_sync_circuit_breaker_defining_failure(|| breaker.throw_exception(), harmless_exception_as_success);
  assert!(is_test_exception(&outcome));
  assert_eq!(breaker.cb().current_failure_count(), 0);
}

// "reset failure count after success method"
#[test]
fn sync_closed_resets_failure_count_after_success_method() {
  let breaker = multi_failure_cb();
  assert_eq!(breaker.cb().current_failure_count(), 0);
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<()>())));
  assert_eq!(breaker.cb().current_failure_count(), 1);
  breaker.cb().succeed();
  assert_eq!(breaker.cb().current_failure_count(), 0);
}

// "throw TimeoutException on callTimeout"
#[test]
fn sync_closed_throws_timeout_exception_on_call_timeout() {
  let breaker = short_call_timeout_cb();
  let outcome = breaker.cb().call_with_sync_circuit_breaker(|| {
    breaker.advance(Duration::from_millis(200));
    Ok::<_, TestException>(())
  });
  assert!(is_timeout(&outcome));
  assert_eq!(breaker.cb().current_failure_count(), 1);
}

// "increment failure count on callTimeout before call finishes"
#[test]
fn sync_closed_increments_failure_count_on_call_timeout_before_call_finishes() {
  let breaker = short_call_timeout_cb();
  let outcome = breaker.cb().call_with_sync_circuit_breaker(|| {
    breaker.advance(Duration::from_millis(100));
    assert_eq!(breaker.cb().current_failure_count(), 1, "the timeout counts while the body still runs");
    breaker.advance(Duration::from_millis(900));
    Ok::<_, TestException>(())
  });
  assert!(is_timeout(&outcome));
}

// "invoke onCallSuccess if call succeeds"
#[test]
fn sync_closed_invokes_on_call_success_if_call_succeeds() {
  let breaker = short_call_timeout_cb();
  assert_eq!(breaker.cb().call_with_sync_circuit_breaker(|| Ok::<_, TestException>(breaker.say_hi())), Ok("hi"));
  check_latch(&breaker.call_success_latch);
  match breaker.expect_msg() {
    | ProbeMessage::Success(value) => assert_between(value, SHORT_CALL_TIMEOUT),
    | other => panic!("expected CBSuccess, got {other:?}"),
  }
}

// "invoke onCallTimeout if call timeouts"
#[test]
fn sync_closed_invokes_on_call_timeout_if_call_timeouts() {
  let breaker = short_call_timeout_cb();
  let outcome = breaker.cb().call_with_sync_circuit_breaker(|| {
    breaker.advance(Duration::from_millis(250));
    Ok::<_, TestException>(())
  });
  assert!(is_timeout(&outcome));
  check_latch(&breaker.call_timeout_latch);
  match breaker.expect_msg() {
    | ProbeMessage::Timeout(value) => assert_between(value, SHORT_CALL_TIMEOUT * 2),
    | other => panic!("expected CBTimeout, got {other:?}"),
  }
}

// "invoke onCallFailure if call fails"
#[test]
fn sync_closed_invokes_on_call_failure_if_call_fails() {
  let breaker = short_call_timeout_cb();
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<()>())));
  check_latch(&breaker.call_failure_latch);
  match breaker.expect_msg() {
    | ProbeMessage::Failure(value) => assert_between(value, SHORT_CALL_TIMEOUT),
    | other => panic!("expected CBFailure, got {other:?}"),
  }
}

// "invoke onOpen if call fails and breaker transits to open state"
#[test]
fn sync_closed_invokes_on_open_if_call_fails_and_breaker_transits_to_open() {
  let breaker = short_call_timeout_cb();
  assert!(is_test_exception(&breaker.cb().call_with_sync_circuit_breaker(|| breaker.throw_exception::<()>())));
  check_latch(&breaker.open_latch);
}

// --- "An asynchronous circuit breaker that is open" ---

// "throw exceptions when called before reset timeout"
#[test]
fn async_open_throws_exceptions_when_called_before_reset_timeout() {
  let breaker = long_reset_timeout_cb();
  let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()));
  check_latch(&breaker.open_latch);
  assert!(is_open_exception(&await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_say_hi()))));
}

// "transition to half-open on reset timeout"
#[test]
fn async_open_transitions_to_half_open_on_reset_timeout() {
  let breaker = short_reset_timeout_cb();
  async_half_open(&breaker, SHORT_RESET_TIMEOUT);
}

// "increase the reset timeout after it transits to open again"
#[test]
fn async_open_increases_the_reset_timeout_after_it_transits_to_open_again() {
  let breaker = non_one_factor_cb();
  let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()));
  check_latch(&breaker.open_latch);
  let short_remaining_duration =
    remaining(&breaker.cb().call_with_sync_circuit_breaker(|| Ok::<_, TestException>(breaker.say_hi())));

  breaker.advance(Duration::from_millis(1000));
  check_latch(&breaker.half_open_latch);

  reset_latch(&breaker.open_latch);
  let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()));
  check_latch(&breaker.open_latch);
  let long_remaining_duration =
    remaining(&breaker.cb().call_with_sync_circuit_breaker(|| Ok::<_, TestException>(breaker.say_hi())));

  assert!(short_remaining_duration < long_remaining_duration);
}

// "invoke onHalfOpen during transition to half-open state"
#[test]
fn async_open_invokes_on_half_open_during_transition_to_half_open() {
  let breaker = short_reset_timeout_cb();
  assert!(is_test_exception(&await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()))));
  breaker.advance(SHORT_RESET_TIMEOUT);
  check_latch(&breaker.half_open_latch);
}

// "invoke onCallBreakerOpen when called before reset timeout"
#[test]
fn async_open_invokes_on_call_breaker_open_when_called_before_reset_timeout() {
  let breaker = long_reset_timeout_cb();
  let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()));
  check_latch(&breaker.open_latch);
  let _refused = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_say_hi()));
  check_latch(&breaker.call_breaker_open_latch);
}

// "invoke onCallFailure when call results in exception"
#[test]
fn async_open_invokes_on_call_failure_when_call_results_in_exception() {
  let breaker = long_reset_timeout_cb();
  let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()));
  check_latch(&breaker.call_failure_latch);
  match breaker.expect_msg() {
    | ProbeMessage::Failure(value) => assert_between(value, LONG_RESET_TIMEOUT),
    | other => panic!("expected CBFailure, got {other:?}"),
  }
}

// --- "An asynchronous circuit breaker that is half-open" ---

// "pass through next call and close on success"
#[test]
fn async_half_open_passes_through_next_call_and_closes_on_success() {
  let breaker = short_reset_timeout_cb();
  async_half_open(&breaker, SHORT_RESET_TIMEOUT);
  assert_eq!(await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_say_hi())), Ok("hi"));
  check_latch(&breaker.closed_latch);
}

// "pass through next call and close on exception when exception is defined as call succeeded"
#[test]
fn async_half_open_closes_on_exception_defined_as_call_succeeded() {
  let breaker = short_reset_timeout_cb();
  async_half_open(&breaker, SHORT_RESET_TIMEOUT);
  let all_return_is_success = |_: &Outcome<String>| false;
  let _ready = await_result(
    breaker.cb().call_with_circuit_breaker_defining_failure(|| breaker.async_throw(), all_return_is_success),
  );
  check_latch(&breaker.closed_latch);
}

// "re-open on exception in call"
#[test]
fn async_half_open_reopens_on_exception_in_call() {
  let breaker = short_reset_timeout_cb();
  async_half_open(&breaker, SHORT_RESET_TIMEOUT);
  reset_latch(&breaker.open_latch);
  assert!(is_test_exception(&await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()))));
  check_latch(&breaker.open_latch);
}

// "re-open on even number when even number is defined as failure"
#[test]
fn async_half_open_reopens_on_even_number_defined_as_failure() {
  let breaker = short_reset_timeout_cb();
  sync_half_open(&breaker, SHORT_RESET_TIMEOUT);
  reset_latch(&breaker.open_latch);
  let outcome =
    await_result(breaker.cb().call_with_circuit_breaker_defining_failure(|| ready(Ok(2)), even_number_is_failure));
  assert_eq!(outcome, Ok(2));
  check_latch(&breaker.open_latch);
}

// "re-open on async failure"
#[test]
fn async_half_open_reopens_on_async_failure() {
  let breaker = short_reset_timeout_cb();
  async_half_open(&breaker, SHORT_RESET_TIMEOUT);
  reset_latch(&breaker.open_latch);
  let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()));
  check_latch(&breaker.open_latch);
}

// "pass through next call and invoke onCallSuccess on success"
#[test]
fn async_half_open_invokes_on_call_success_on_success() {
  let breaker = short_reset_timeout_cb();
  async_half_open(&breaker, SHORT_RESET_TIMEOUT);
  let _hi = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_say_hi()));
  check_latch(&breaker.call_success_latch);
  assert!(matches!(breaker.expect_msg(), ProbeMessage::Failure(_)));
  match breaker.expect_msg() {
    | ProbeMessage::Success(value) => assert_between(value, SHORT_RESET_TIMEOUT),
    | other => panic!("expected CBSuccess, got {other:?}"),
  }
}

// "pass through next call and invoke onCallFailure on failure"
#[test]
fn async_half_open_invokes_on_call_failure_on_failure() {
  let breaker = short_reset_timeout_cb();
  async_half_open(&breaker, SHORT_RESET_TIMEOUT);
  check_latch(&breaker.call_failure_latch);
  reset_latch(&breaker.call_failure_latch);
  let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()));
  check_latch(&breaker.call_failure_latch);
  assert!(matches!(breaker.expect_msg(), ProbeMessage::Failure(_)));
  match breaker.expect_msg() {
    | ProbeMessage::Failure(value) => assert_between(value, SHORT_RESET_TIMEOUT),
    | other => panic!("expected CBFailure, got {other:?}"),
  }
}

// "pass through next call and invoke onCallTimeout on timeout"
#[test]
fn async_half_open_invokes_on_call_timeout_on_timeout() {
  let breaker = short_call_timeout_cb();
  async_half_open(&breaker, Duration::from_millis(500));
  let mut call = Box::pin(breaker.cb().call_with_circuit_breaker(|| breaker.async_sleep(Duration::from_millis(200))));
  assert!(poll(&mut call).is_pending());
  breaker.advance(Duration::from_millis(200));
  check_latch(&breaker.call_timeout_latch);
  assert!(matches!(breaker.expect_msg(), ProbeMessage::Failure(_)));
  match breaker.expect_msg() {
    | ProbeMessage::Timeout(value) => assert_between(value, SHORT_CALL_TIMEOUT * 2),
    | other => panic!("expected CBTimeout, got {other:?}"),
  }
}

// "pass through next call and invoke onCallBreakerOpen while executing other"
#[test]
fn async_half_open_invokes_on_call_breaker_open_while_executing_other() {
  let breaker = short_reset_timeout_cb();
  async_half_open(&breaker, SHORT_RESET_TIMEOUT);
  let mut probe = Box::pin(breaker.cb().call_with_circuit_breaker(|| breaker.async_sleep(Duration::from_millis(250))));
  assert!(poll(&mut probe).is_pending());
  let _refused = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_say_hi()));
  check_latch(&breaker.call_breaker_open_latch);
}

// "pass through next call and invoke onOpen after transition to open state"
#[test]
fn async_half_open_invokes_on_open_after_transition_to_open_state() {
  let breaker = short_reset_timeout_cb();
  async_half_open(&breaker, SHORT_RESET_TIMEOUT);
  let _hi = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_say_hi()));
  check_latch(&breaker.call_success_latch);
}

// --- "An asynchronous circuit breaker that is closed" ---

// "allow calls through"
#[test]
fn async_closed_allows_calls_through() {
  let breaker = long_call_timeout_cb();
  assert_eq!(await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_say_hi())), Ok("hi"));
}

// "increment failure count on exception"
#[test]
fn async_closed_increments_failure_count_on_exception() {
  let breaker = long_call_timeout_cb();
  assert!(is_test_exception(&await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()))));
  check_latch(&breaker.open_latch);
  assert_eq!(breaker.cb().current_failure_count(), 1);
}

// "increment failure count on even number when even number is considered failure"
#[test]
fn async_closed_increments_failure_count_on_even_number_considered_failure() {
  let breaker = long_call_timeout_cb();
  assert_eq!(breaker.cb().current_failure_count(), 0);
  let result =
    await_result(breaker.cb().call_with_circuit_breaker_defining_failure(|| ready(Ok(2)), even_number_is_failure));
  check_latch(&breaker.open_latch);
  assert_eq!(breaker.cb().current_failure_count(), 1);
  assert_eq!(result, Ok(2));
}

// "increment failure count on async failure"
#[test]
fn async_closed_increments_failure_count_on_async_failure() {
  let breaker = long_call_timeout_cb();
  let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()));
  check_latch(&breaker.open_latch);
  assert_eq!(breaker.cb().current_failure_count(), 1);
}

// "reset failure count after success"
#[test]
fn async_closed_resets_failure_count_after_success() {
  let breaker = multi_failure_cb();
  let _hi = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_say_hi()));
  for _ in 1..=4 {
    let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()));
  }
  assert_eq!(breaker.cb().current_failure_count(), 4);
  let _hi = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_say_hi()));
  assert_eq!(breaker.cb().current_failure_count(), 0);
}

// "reset failure count after exception in call when exception is defined as Success"
#[test]
fn async_closed_resets_failure_count_after_exception_defined_as_success() {
  let breaker = multi_failure_cb();
  for _ in 1..=4 {
    let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<String>()));
  }
  assert_eq!(breaker.cb().current_failure_count(), 4);
  let harmless_exception_as_success = |result: &Outcome<String>| match result {
    | Ok(_) => false,
    | Err(error) => error.as_failed() != Some(&TestException),
  };
  let _harmless = await_result(
    breaker.cb().call_with_circuit_breaker_defining_failure(|| breaker.async_throw(), harmless_exception_as_success),
  );
  assert_eq!(breaker.cb().current_failure_count(), 0);
}

// "increment failure count on callTimeout"
#[test]
fn async_closed_increments_failure_count_on_call_timeout() {
  let breaker = short_call_timeout_cb();
  let mut fut = Box::pin(breaker.cb().call_with_circuit_breaker(|| breaker.async_sleep(Duration::from_millis(150))));
  assert!(poll(&mut fut).is_pending());
  breaker.advance(Duration::from_millis(150));
  check_latch(&breaker.open_latch);
  assert_eq!(breaker.cb().current_failure_count(), 1);
  match poll(&mut fut) {
    | Poll::Ready(outcome) => assert!(is_timeout(&outcome), "the timeout came before the body ended"),
    | Poll::Pending => panic!("the call ended with its timeout"),
  }
}

// "invoke onCallSuccess if call succeeds"
#[test]
fn async_closed_invokes_on_call_success_if_call_succeeds() {
  let breaker = short_call_timeout_cb();
  let _hi = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_say_hi()));
  check_latch(&breaker.call_success_latch);
  match breaker.expect_msg() {
    | ProbeMessage::Success(value) => assert_between(value, SHORT_CALL_TIMEOUT),
    | other => panic!("expected CBSuccess, got {other:?}"),
  }
}

// "invoke onCallTimeout if call timeouts"
#[test]
fn async_closed_invokes_on_call_timeout_if_call_timeouts() {
  let breaker = short_call_timeout_cb();
  let mut call = Box::pin(breaker.cb().call_with_circuit_breaker(|| breaker.async_sleep(Duration::from_millis(250))));
  assert!(poll(&mut call).is_pending());
  breaker.advance(Duration::from_millis(250));
  check_latch(&breaker.call_timeout_latch);
  match breaker.expect_msg() {
    | ProbeMessage::Timeout(value) => assert_between(value, SHORT_CALL_TIMEOUT * 2),
    | other => panic!("expected CBTimeout, got {other:?}"),
  }
}

// "invoke onCallFailure if call fails"
#[test]
fn async_closed_invokes_on_call_failure_if_call_fails() {
  let breaker = short_call_timeout_cb();
  let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()));
  check_latch(&breaker.call_failure_latch);
  match breaker.expect_msg() {
    | ProbeMessage::Failure(value) => assert_between(value, SHORT_CALL_TIMEOUT),
    | other => panic!("expected CBFailure, got {other:?}"),
  }
}

// "invoke onOpen if call fails and breaker transits to open state"
#[test]
fn async_closed_invokes_on_open_if_call_fails_and_breaker_transits_to_open() {
  let breaker = short_call_timeout_cb();
  let _failed = await_result(breaker.cb().call_with_circuit_breaker(|| breaker.async_throw::<()>()));
  check_latch(&breaker.open_latch);
}

// An identified asynchronous circuit breaker must: be closed after success result
#[test]
fn identified_closed_after_success() {
  assert!(identified_cases().closed_after_success);
}

// An identified asynchronous circuit breaker must: be closed after throw allowable exception
#[test]
fn identified_closed_after_allowable_exception() {
  assert!(identified_cases().closed_after_allowable_exception);
}

// An identified asynchronous circuit breaker must: be open after throw exception and half-open after reset timeout
#[test]
fn identified_half_open_after_reset() {
  assert!(identified_cases().half_open_after_reset);
}

// An identified asynchronous circuit breaker must: be closed again after success result
#[test]
fn identified_reclosed_after_success() {
  assert!(identified_cases().reclosed_after_success);
}

// An identified asynchronous circuit breaker must: be open after pass custom failure function and throw allowable exception
#[test]
fn identified_open_after_custom_failure() {
  assert!(identified_cases().open_after_custom_failure);
}
