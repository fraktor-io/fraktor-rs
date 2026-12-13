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

//! Ported from Pekko's `org.apache.pekko.pattern.RetrySpec`.

use core::cell::{Cell, RefCell};
use core::future::{poll_fn, ready, Future};
use core::pin::{pin, Pin};
use core::task::{Context, Poll, Waker};
use core::time::Duration;

use fraktor_actor_kernel::kernel::pattern::{retry, retry_with};

const DELAY: Duration = Duration::from_millis(100);

#[derive(Debug, PartialEq, Eq)]
struct IllegalState<T>(T);

#[derive(Debug, PartialEq, Eq)]
struct IllegalArgument;

#[derive(Default)]
struct Clock(Cell<Duration>);

impl Clock {
  fn after(&self, delay: Duration) -> impl Future<Output = ()> + '_ {
    let deadline = self.0.get() + delay;
    poll_fn(move |_| if self.0.get() >= deadline { Poll::Ready(()) } else { Poll::Pending })
  }

  fn advance(&self, duration: Duration) {
    self.0.set(self.0.get() + duration);
  }

  fn drive<F: Future>(&self, future: F, delay: Duration, retries: usize) -> F::Output {
    let mut future = pin!(future);
    for _ in 0..retries {
      assert!(poll(future.as_mut()).is_pending(), "expected the next retry to wait");
      self.advance(delay);
    }
    ready_output(future)
  }
}

fn poll<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
  future.poll(&mut Context::from_waker(Waker::noop()))
}

fn ready_output<F: Future>(future: Pin<&mut F>) -> F::Output {
  match poll(future) {
    | Poll::Ready(result) => result,
    | Poll::Pending => panic!("expected the result without advancing the clock"),
  }
}

fn count_attempt(attempts: &Cell<u32>) -> u32 {
  let number = attempts.get() + 1;
  attempts.set(number);
  number
}

// --- "pattern.retry must" ---

// "run a successful Future immediately"
#[test]
fn successful_future_runs_immediately() {
  let clock = Clock::default();
  let result =
    retry_with(|| Ok(ready(Ok::<_, IllegalArgument>(5))), 5, Result::is_err, |_| clock.after(Duration::from_secs(1)));
  assert_eq!(ready_output(pin!(result)), Ok(5));
}

// "run a successful Future only once"
#[test]
fn successful_future_runs_once() {
  let clock = Clock::default();
  let attempts = Cell::new(0);
  let result = retry_with(
    || Ok(ready(Ok::<_, IllegalArgument>(count_attempt(&attempts)))),
    5,
    Result::is_err,
    |_| clock.after(Duration::from_secs(1)),
  );
  assert_eq!(attempts.get(), 0);
  assert_eq!(ready_output(pin!(result)), Ok(1));
  assert_eq!(attempts.get(), 1);
}

// "eventually return a failure for a Future that will never succeed"
#[test]
fn always_failing_future_returns_failure() {
  let clock = Clock::default();
  let attempts = Cell::new(0);
  let attempt = || {
    count_attempt(&attempts);
    Ok(ready(Err::<i32, _>(IllegalState("Mexico"))))
  };
  let result = retry_with(attempt, 5, Result::is_err, |_| clock.after(DELAY));
  assert_eq!(clock.drive(result, DELAY, 5), Err(IllegalState("Mexico")));
  assert_eq!(attempts.get(), 6);
}

// "return a success for a Future that succeeds eventually"
#[test]
fn eventual_success_is_returned() {
  let clock = Clock::default();
  let attempts = Cell::new(0);
  let attempt = || {
    let number = count_attempt(&attempts);
    Ok(ready(if number <= 5 { Err(IllegalState(number)) } else { Ok(5) }))
  };
  let result = retry_with(attempt, 10, Result::is_err, |_| clock.after(DELAY));
  assert_eq!(clock.drive(result, DELAY, 5), Ok(5));
  assert_eq!(attempts.get(), 6);
}

// "return a failure for a Future that would have succeeded but additional attempts were exhausted"
#[test]
fn exhaustion_returns_last_failure() {
  let clock = Clock::default();
  let attempts = Cell::new(0);
  let attempt = || {
    let number = count_attempt(&attempts);
    Ok(ready(if number <= 10 { Err(IllegalState(number)) } else { Ok(5) }))
  };
  let result = retry_with(attempt, 5, Result::is_err, |_| clock.after(DELAY));
  assert_eq!(clock.drive(result, DELAY, 5), Err(IllegalState(6)));
  assert_eq!(attempts.get(), 6);
}

// "return a failure for a Future that would have succeeded but additional attempts were exhausted with delay function"
#[test]
fn delay_function_receives_each_retry_number() {
  let clock = Clock::default();
  let attempts = Cell::new(0);
  let delays = RefCell::new(Vec::new());
  let attempt = || {
    let number = count_attempt(&attempts);
    Ok(ready(if number <= 10 { Err(IllegalState(number)) } else { Ok(5) }))
  };
  let mut result = pin!(retry_with(attempt, 5, Result::is_err, |number| {
    delays.borrow_mut().push(number.get());
    clock.after(DELAY * u32::try_from(number.get()).expect("small retry number"))
  }));
  let millisecond = Duration::from_millis(1);
  for number in 1..=5 {
    assert_eq!(poll(result.as_mut()), Poll::Pending);
    assert_eq!(attempts.get(), number);
    clock.advance(DELAY * number - millisecond);
    assert_eq!(poll(result.as_mut()), Poll::Pending);
    assert_eq!(attempts.get(), number);
    clock.advance(millisecond);
  }
  assert_eq!(ready_output(result), Err(IllegalState(6)));
  assert_eq!(attempts.get(), 6);
  assert_eq!(*delays.borrow(), [1, 2, 3, 4, 5]);
}

// "retry can be attempted without any delay"
#[test]
fn no_delay_runs_all_attempts_on_first_poll() {
  let attempts = Cell::new(0);
  let attempt = || {
    let number = count_attempt(&attempts);
    Ok(ready(if number <= 1000 { Err(IllegalState(number)) } else { Ok(1) }))
  };
  assert_eq!(ready_output(pin!(retry(attempt, 999))), Err(IllegalState(1000)));
  assert_eq!(attempts.get(), 1000);
}

// "make one attempt when no additional attempts are configured"
#[test]
fn zero_additional_attempts_still_run_once() {
  let clock = Clock::default();
  let attempts = Cell::new(0);
  let result = retry_with(
    || Ok(ready(Ok::<_, IllegalArgument>(count_attempt(&attempts)))),
    0,
    Result::is_err,
    |_| clock.after(DELAY),
  );
  assert_eq!(ready_output(pin!(result)), Ok(1));
  assert_eq!(attempts.get(), 1);
}

// "not make an additional attempt when none are configured"
#[test]
fn zero_additional_attempts_return_first_failure() {
  let clock = Clock::default();
  let attempts = Cell::new(0);
  let result = retry_with(
    || Ok(ready(Err::<i32, _>(IllegalState(count_attempt(&attempts))))),
    0,
    Result::is_err,
    |_| clock.after(DELAY),
  );
  assert_eq!(ready_output(pin!(result)), Err(IllegalState(1)));
  assert_eq!(attempts.get(), 1);
}

// "handle thrown exceptions in same way as failed Future"
#[test]
fn factory_errors_are_retried() {
  let clock = Clock::default();
  let attempts = Cell::new(0);
  let attempt = || {
    let number = count_attempt(&attempts);
    if number <= 5 {
      Err(IllegalState(number))
    } else {
      Ok(ready(Ok(5)))
    }
  };
  let result = retry_with(attempt, 10, Result::is_err, |_| clock.after(DELAY));
  assert_eq!(clock.drive(result, DELAY, 5), Ok(5));
  assert_eq!(attempts.get(), 6);
}

// "be able to retry with predicate for value"
#[test]
fn predicate_retries_successful_values() {
  let clock = Clock::default();
  let attempts = Cell::new(0);
  let attempt = || Ok(ready(Ok::<_, IllegalArgument>(count_attempt(&attempts))));
  let result = retry_with(attempt, 10, |result| matches!(result, Ok(value) if *value < 5), |_| clock.after(DELAY));
  assert_eq!(clock.drive(result, DELAY, 4), Ok(5));
  assert_eq!(attempts.get(), 5);
}

// "be able to skip retry with predicate for exception"
#[test]
fn predicate_declines_a_given_error() {
  let clock = Clock::default();
  let attempts = Cell::new(0);
  let attempt = || {
    count_attempt(&attempts);
    Ok(ready(Err::<u32, _>(IllegalArgument)))
  };
  let result = retry_with(attempt, 10, |result| !matches!(result, Err(IllegalArgument)), |_| clock.after(DELAY));
  assert_eq!(ready_output(pin!(result)), Err(IllegalArgument));
  assert_eq!(attempts.get(), 1);
}
