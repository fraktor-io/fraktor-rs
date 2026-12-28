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

//! A body that panics is a failed call, as a body that throws is in Pekko
//! (`CircuitBreaker.scala:399-408`, `:806-808`, `:843-853`; #2754).

use std::fmt;
use std::future::{pending, poll_fn, ready, Future, Pending};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::InlineTaskExecutor;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  config::CircuitBreakerSettings, error::CircuitBreakerError, CircuitBreaker, CircuitBreakerCall,
};

use super::support::SteppedScheduler;

type Outcome = Result<(), CircuitBreakerError<u8>>;

const CALL_TIMEOUT: Duration = Duration::from_secs(1);

fn breaker(max_failures: u32, call_timeout: Duration) -> CircuitBreaker {
  let scheduler = SteppedScheduler::new();
  let settings = CircuitBreakerSettings::new(max_failures, call_timeout, Duration::from_secs(10));
  CircuitBreaker::new(scheduler.clone(), Arc::new(InlineTaskExecutor::new()), settings, scheduler)
}

fn end(call: CircuitBreakerCall<(), u8>) -> Outcome {
  match pin!(call).poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(outcome) => outcome,
    | Poll::Pending => panic!("the body has ended"),
  }
}

/// The three places a body can panic.
fn panicking_calls() -> [fn(&CircuitBreaker) -> Outcome; 3] {
  [
    |breaker| end(breaker.call_with_circuit_breaker(|| -> Result<Pending<_>, _> { panic!("the body fails") })),
    |breaker| end(breaker.call_with_circuit_breaker(|| Ok(poll_fn(|_| panic!("the body fails"))))),
    |breaker| breaker.call_with_sync_circuit_breaker(|| panic!("the body fails")),
  ]
}

#[test]
fn a_body_that_panics_counts_as_a_failed_call() {
  for call in panicking_calls() {
    for call_timeout in [Duration::ZERO, CALL_TIMEOUT] {
      let breaker = breaker(2, call_timeout);

      let outcome = call(&breaker);

      assert_eq!(breaker.current_failure_count(), 1, "with a call timeout of {call_timeout:?}");
      match outcome {
        | Err(CircuitBreakerError::Panicked(error)) => {
          assert_eq!(error.downcast_ref::<&'static str>(), Some(&"the body fails"));
        },
        | other => panic!("expected the body's panic, got {other:?}"),
      }
      assert!(call(&breaker).is_err());
      assert!(breaker.is_open(), "the second panic opens the breaker");
    }
  }
}

#[test]
fn a_body_that_panics_is_judged_as_any_failed_call() {
  let breaker = breaker(1, CALL_TIMEOUT);
  let call = breaker.call_with_circuit_breaker_defining_failure(
    || -> Result<Pending<Result<(), u8>>, _> { panic!("the body fails") },
    |outcome| !matches!(outcome, Err(CircuitBreakerError::Panicked(_))),
  );

  assert!(matches!(end(call), Err(CircuitBreakerError::Panicked(_))));
  assert!(breaker.is_closed(), "the judgment makes the panic a success");
}

#[test]
fn a_failed_call_leaves_the_next_one_to_run() {
  let breaker = breaker(2, CALL_TIMEOUT);
  for call in panicking_calls() {
    assert!(call(&breaker).is_err());
    assert_eq!(end(breaker.call_with_circuit_breaker(|| Ok(ready(Ok(()))))), Ok(()));
    assert_eq!(breaker.current_failure_count(), 0, "the success resets the count");
  }
}

#[test]
fn a_panic_is_equal_to_itself_only() {
  let breaker = breaker(5, CALL_TIMEOUT);
  let panicked = || breaker.call_with_sync_circuit_breaker(|| -> Result<(), u8> { panic!("the body fails") });
  let first = panicked();

  assert_eq!(first, first.clone());
  assert_ne!(first, panicked(), "Pekko compares exceptions by reference");
}

#[derive(Debug)]
struct PanickingDisplay;

impl fmt::Display for PanickingDisplay {
  fn fmt(&self, _formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    panic!("display fails")
  }
}

#[test]
fn a_judgment_error_whose_display_panics_still_settles_a_timeout() {
  let scheduler = SteppedScheduler::new();
  let settings = CircuitBreakerSettings::new(1, CALL_TIMEOUT, Duration::from_secs(10));
  let breaker =
    CircuitBreaker::new(scheduler.clone(), Arc::new(InlineTaskExecutor::new()), settings, scheduler.clone());
  let timeouts = Arc::new(AtomicUsize::new(0));
  breaker.on_call_timeout({
    let timeouts = Arc::clone(&timeouts);
    move |_| {
      timeouts.fetch_add(1, Ordering::SeqCst);
    }
  });
  let mut call = pin!(breaker.call_with_circuit_breaker_defining_failure(
    || Ok(pending::<Result<(), u8>>()),
    |_| Err(ActorError::custom(PanickingDisplay)),
  ));
  let mut context = Context::from_waker(Waker::noop());
  assert!(call.as_mut().poll(&mut context).is_pending());

  scheduler.advance_until(CALL_TIMEOUT);

  assert_eq!(timeouts.load(Ordering::SeqCst), 1);
  assert!(breaker.is_closed());
  assert!(matches!(call.as_mut().poll(&mut context), Poll::Ready(Err(error)) if error.is_timeout()));
}
