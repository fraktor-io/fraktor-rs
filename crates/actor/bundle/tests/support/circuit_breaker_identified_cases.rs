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

//! The five identified scenarios of Pekko v2.0.0 CircuitBreakerSpec:762-800.

use core::any::type_name;
use core::future::ready;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, OnceLock};

use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  CircuitBreaker, CircuitBreakerConfig, CircuitBreakerError, CircuitBreakersConfig,
};
use fraktor_actor_port::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;

#[derive(Debug, PartialEq, Eq)]
struct AllowException;

#[derive(Debug, PartialEq, Eq)]
struct TestException;

#[derive(Debug, PartialEq, Eq)]
enum Event {
  Success,
  Open,
  HalfOpen,
  Closed,
}

#[derive(Default)]
struct SpecClock(AtomicU64);

impl Clock for SpecClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::Acquire))
  }
}

fn listen(breaker: &CircuitBreaker) -> Receiver<Event> {
  let (events, observed) = mpsc::channel();
  let successes = events.clone();
  let opened = events.clone();
  let half_opened = events.clone();
  breaker
    .on_call_success(move |_| successes.send(Event::Success).unwrap())
    .on_open(move || opened.send(Event::Open).unwrap())
    .on_half_open(move || half_opened.send(Event::HalfOpen).unwrap())
    .on_close(move || events.send(Event::Closed).unwrap());
  observed
}

fn poll_result<T>(future: impl Future<Output = T>) -> Poll<T> {
  pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

pub(crate) struct IdentifiedCases {
  pub(crate) closed_after_success: bool,
  pub(crate) closed_after_allowable_exception: bool,
  pub(crate) half_open_after_reset: bool,
  pub(crate) reclosed_after_success: bool,
  pub(crate) open_after_custom_failure: bool,
}

pub(crate) fn identified_cases() -> &'static IdentifiedCases {
  static CASES: OnceLock<IdentifiedCases> = OnceLock::new();
  CASES.get_or_init(run_cases)
}

// The original declares one identified breaker before the five cases. Record
// results in that order even when Rust selects an individual test or runs
// its test functions in parallel.
fn run_cases() -> IdentifiedCases {
  let config = CircuitBreakerConfig {
    max_failures: Some(1),
    call_timeout: Some(Duration::from_millis(100)),
    reset_timeout: Some(Duration::from_millis(200)),
    exception_allowlist: Some([type_name::<AllowException>().into()].into()),
    ..CircuitBreakerConfig::default()
  };
  let setup = ActorSystemSetup::empty().with_setup(CircuitBreakersConfig::default().with_section("identified", config));
  let clock = Arc::new(SpecClock::default());
  let mut spec =
    FraktorSpec::with_setup("IdentifiedCircuitBreakerSpec", (setup).with_setup(ClockSetup::new(clock.clone())));
  let cb = CircuitBreaker::lookup("identified", spec.system_mut()).unwrap();
  let observed = listen(&cb);
  let wait = spec.test_kit_settings().dilated(Duration::from_secs(2));
  let event = || observed.recv_timeout(wait).ok();

  let success = poll_result(cb.call_with_circuit_breaker(|| Ok(ready(Ok::<_, TestException>("hi")))));
  let notified = event();
  let closed_after_success = success == Poll::Ready(Ok("hi")) && notified == Some(Event::Success) && cb.is_closed();

  let allowed = || Ok(ready(Err::<&str, _>(AllowException)));
  let result = poll_result(cb.call_with_circuit_breaker(allowed));
  let notified = event();
  let closed_after_allowable_exception = result == Poll::Ready(Err(CircuitBreakerError::Failed(AllowException)))
    && notified == Some(Event::Success)
    && cb.is_closed()
    && cb.current_failure_count() == 0;

  let result = poll_result(cb.call_with_circuit_breaker(|| Ok(ready(Err::<&str, _>(TestException)))));
  let opened = event() == Some(Event::Open) && cb.is_open();
  spec.system_mut().run_until_idle();
  clock.0.store(250, Ordering::Release);
  spec.system_mut().run_until_idle();
  let half_open = event() == Some(Event::HalfOpen) && cb.is_half_open();
  let half_open_after_reset =
    result == Poll::Ready(Err(CircuitBreakerError::Failed(TestException))) && opened && half_open;

  let result = poll_result(cb.call_with_circuit_breaker(|| Ok(ready(Ok::<_, TestException>("hi")))));
  let events = (event(), event());
  let reclosed_after_success = result == Poll::Ready(Ok("hi"))
    && matches!(events, (Some(Event::Success), Some(Event::Closed)) | (Some(Event::Closed), Some(Event::Success)))
    && cb.is_closed();

  let result = poll_result(cb.call_with_circuit_breaker_defining_failure(allowed, Result::is_err));
  let notified = event();
  let open_after_custom_failure = result == Poll::Ready(Err(CircuitBreakerError::Failed(AllowException)))
    && notified == Some(Event::Open)
    && cb.is_open();

  IdentifiedCases {
    closed_after_success,
    closed_after_allowable_exception,
    half_open_after_reset,
    reclosed_after_success,
    open_after_custom_failure,
  }
}
