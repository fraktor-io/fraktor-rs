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

//! Ported from Pekko's `org.apache.pekko.pattern.CircuitBreakerMTSpec` (v2.0.0,
//! `actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerMTSpec.scala`).
//!
//! The calls are made on the test thread, as Pekko's `withCircuitBreaker`
//! admits them there, and each call's future runs on a thread of its own, as
//! Pekko's run on the dispatcher. The reset timer runs on a stepped scheduler,
//! so "after a while" is a step of its clock.

mod support {
  mod stepped_scheduler;
  mod stepped_scheduler_advance;

  pub(super) use stepped_scheduler::SteppedScheduler;
}

use std::collections::BTreeSet;
use std::env;
use std::future::{ready, Future};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

// Links the std execution host the kernel's locks name their callers with.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::scheduler::{InlineTaskExecutor, Scheduler, TaskExecutor};
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  CircuitBreaker, CircuitBreakerError, CircuitBreakerSettings,
};
use fraktor_actor_port::Clock;
use support::SteppedScheduler;

const CALL_TIMEOUT: Duration = Duration::from_secs(2);
const RESET_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_FAILURES: u32 = 5;
const NUMBER_OF_TEST_CALLS: usize = 100;
const AWAIT: Duration = Duration::from_secs(5);

/// Pekko's `5.seconds.dilated`: `AWAIT` times `FRAKTOR_TEST_TIME_FACTOR`.
fn await_limit() -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  Duration::try_from_secs_f64(AWAIT.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

/// Pekko's `TestLatch`.
struct TestLatch {
  count: Mutex<usize>,
  zero: Condvar,
}

impl TestLatch {
  fn new(count: usize) -> Arc<Self> {
    Arc::new(Self { count: Mutex::new(count), zero: Condvar::new() })
  }

  fn count_down(&self) {
    let mut count = self.count.lock().unwrap();
    *count = count.saturating_sub(1);
    if *count == 0 {
      self.zero.notify_all();
    }
  }

  fn ready(&self, timeout: Duration) -> bool {
    let count = self.count.lock().unwrap();
    let (count, _) = self.zero.wait_timeout_while(count, timeout, |count| *count > 0).unwrap();
    *count == 0
  }
}

struct ThreadWaker(Thread);

impl Wake for ThreadWaker {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }
}

/// Pekko's `Await.result(future, 5.seconds.dilated)`: fails the test when
/// the future has not completed by then.
fn block_on<F: Future>(future: F) -> F::Output {
  let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
  let mut context = Context::from_waker(&waker);
  let mut future = pin!(future);
  let deadline = Instant::now() + await_limit();
  loop {
    match future.as_mut().poll(&mut context) {
      | Poll::Ready(output) => return output,
      | Poll::Pending => {
        let left = deadline.saturating_duration_since(Instant::now());
        assert!(!left.is_zero(), "the future completes within {:?}", await_limit());
        thread::park_timeout(left);
      },
    }
  }
}

struct Fixture {
  scheduler: Arc<SteppedScheduler>,
  breaker: CircuitBreaker,
}

fn new_breaker() -> Fixture {
  let scheduler = SteppedScheduler::new();
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let breaker = CircuitBreaker::new(
    Arc::clone(&scheduler) as Arc<dyn Scheduler>,
    executor,
    CircuitBreakerSettings::new(MAX_FAILURES, CALL_TIMEOUT, RESET_TIMEOUT),
    Arc::clone(&scheduler) as Arc<dyn Clock>,
  );
  Fixture { scheduler, breaker }
}

/// Returns true if the breaker is open.
fn failing_call(breaker: &CircuitBreaker) -> bool {
  let call = breaker.call_with_circuit_breaker(|| ready(Err::<(), _>("FAIL")));
  matches!(block_on(call), Err(CircuitBreakerError::Open(_)))
}

fn open_breaker(breaker: &CircuitBreaker) {
  for _ in 1..=MAX_FAILURES + 1 {
    failing_call(breaker);
  }
  assert!((0..NUMBER_OF_TEST_CALLS).any(|_| failing_call(breaker)), "the failing calls open the breaker");
}

/// Waits "a while": until the reset timer the opening scheduled has run.
fn await_reset(fixture: &Fixture) {
  let (reset, _) = fixture
    .scheduler
    .scheduled()
    .into_iter()
    .rev()
    .find(|(_, delay)| *delay == RESET_TIMEOUT)
    .expect("opening schedules the reset");
  assert!(fixture.scheduler.is_pending(reset));
  fixture.scheduler.advance_until(fixture.scheduler.deadline(reset));
}

fn test_calls_with_breaker(breaker: &CircuitBreaker) -> Vec<String> {
  let a_few_active = TestLatch::new(5);
  let mut running = Vec::with_capacity(NUMBER_OF_TEST_CALLS);
  for _ in 0..NUMBER_OF_TEST_CALLS {
    let active = Arc::clone(&a_few_active);
    let call = breaker.call_with_circuit_breaker(move || async move {
      active.count_down();
      assert!(active.ready(await_limit()), "a few calls run at once");
      Ok::<_, ()>("succeed")
    });
    let refused = Arc::clone(&a_few_active);
    running.push(thread::spawn(move || match block_on(call) {
      | Ok(result) => result.to_string(),
      | Err(CircuitBreakerError::Open(_)) => {
        refused.count_down();
        "CBO".to_string()
      },
      | Err(other) => panic!("unexpected failure {other:?}"),
    }));
  }
  running.into_iter().map(|thread| thread.join().unwrap()).collect()
}

fn set(results: &[String]) -> BTreeSet<&str> {
  results.iter().map(String::as_str).collect()
}

// --- "A circuit breaker being called by many threads" ---

// "allow many calls while in closed state with no errors"
#[test]
fn allows_many_calls_while_in_closed_state_with_no_errors() {
  let fixture = new_breaker();
  let result = test_calls_with_breaker(&fixture.breaker);
  assert_eq!(result.len(), NUMBER_OF_TEST_CALLS);
  assert_eq!(set(&result), BTreeSet::from(["succeed"]));
}

// "transition to open state upon reaching failure limit and fail-fast"
#[test]
fn transitions_to_open_state_upon_reaching_failure_limit_and_fails_fast() {
  let fixture = new_breaker();
  open_breaker(&fixture.breaker);
  let result = test_calls_with_breaker(&fixture.breaker);
  assert_eq!(result.len(), NUMBER_OF_TEST_CALLS);
  assert_eq!(set(&result), BTreeSet::from(["CBO"]));
}

// "allow a single call through in half-open state"
#[test]
fn allows_a_single_call_through_in_half_open_state() {
  let fixture = new_breaker();
  let half_open_latch = TestLatch::new(1);
  fixture.breaker.on_half_open({
    let latch = Arc::clone(&half_open_latch);
    move || latch.count_down()
  });

  open_breaker(&fixture.breaker);
  await_reset(&fixture);
  assert!(half_open_latch.ready(await_limit()));

  let result = test_calls_with_breaker(&fixture.breaker);
  assert_eq!(result.len(), NUMBER_OF_TEST_CALLS);
  assert_eq!(set(&result), BTreeSet::from(["CBO", "succeed"]));
}

// "recover and reset the breaker after the reset timeout"
#[test]
fn recovers_and_resets_the_breaker_after_the_reset_timeout() {
  let fixture = new_breaker();
  let half_open_latch = TestLatch::new(1);
  fixture.breaker.on_half_open({
    let latch = Arc::clone(&half_open_latch);
    move || latch.count_down()
  });
  open_breaker(&fixture.breaker);
  await_reset(&fixture);
  assert!(half_open_latch.ready(await_limit()));

  let closed = Arc::new(AtomicUsize::new(0));
  fixture.breaker.on_close({
    let closed = Arc::clone(&closed);
    move || {
      closed.fetch_add(1, Ordering::SeqCst);
    }
  });
  assert_eq!(block_on(fixture.breaker.call_with_circuit_breaker(|| ready(Ok::<_, ()>("succeed")))), Ok("succeed"));
  assert_eq!(closed.load(Ordering::SeqCst), 1);

  let result = test_calls_with_breaker(&fixture.breaker);
  assert_eq!(result.len(), NUMBER_OF_TEST_CALLS);
  assert_eq!(set(&result), BTreeSet::from(["succeed"]));
}
