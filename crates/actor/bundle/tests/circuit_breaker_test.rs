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

//! Ported from Pekko's `org.apache.pekko.pattern.CircuitBreakerTest` (v2.0.0,
//! `actor-tests/src/test/java/org/apache/pekko/pattern/CircuitBreakerTest.java`).
//!
//! The Java API's `CompletionStage` and `BiFunction<Optional<T>,
//! Optional<Throwable>, Boolean>` are a Rust future and a closure over the
//! call's `Result`.

use std::future::{ready, Future};
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::SystemClock;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  config::CircuitBreakerSettings, error::CircuitBreakerError, CircuitBreaker, CircuitBreakerCall,
};

const FIVE_SECONDS: Duration = Duration::from_secs(5);
const FIVE_HUNDRED_MILLIS: Duration = Duration::from_millis(500);

fn breaker(system: &ActorSystem) -> CircuitBreaker {
  CircuitBreaker::new(
    system.scheduler(),
    system.execution_context(),
    CircuitBreakerSettings::new(1, FIVE_SECONDS, FIVE_HUNDRED_MILLIS),
    Arc::new(SystemClock::new()),
  )
}

/// `Await.result` on a call whose body is a completed future.
fn await_result<T, E>(call: CircuitBreakerCall<T, E>) -> Result<T, CircuitBreakerError<E>> {
  match pin!(call).poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(result) => result,
    | Poll::Pending => panic!("a completed body ends its call"),
  }
}

// "useCircuitBreakerWithCompletableFuture"
#[test]
fn use_circuit_breaker_with_completable_future() {
  let system = ActorSystem::new("JavaAPI", Arc::new(ChannelBoundary::new()));
  let breaker = breaker(&system);

  let res = breaker.call_with_circuit_breaker(|| Ok(ready(Ok::<_, ()>("hello"))));

  assert_eq!(await_result(res), Ok("hello"));
}

// "useCircuitBreakerWithCompletableFutureAndCustomDefineFailure"
#[test]
fn use_circuit_breaker_with_completable_future_and_custom_define_failure() {
  let system = ActorSystem::new("JavaAPI", Arc::new(ChannelBoundary::new()));
  let breaker = breaker(&system);
  let fn_ = |result: &Result<&str, CircuitBreakerError<()>>| result.as_ref().is_ok_and(|value| *value == "hello");

  let res = breaker.call_with_circuit_breaker_defining_failure(|| Ok(ready(Ok::<_, ()>("hello"))), fn_);

  assert_eq!(await_result(res), Ok("hello"));
  assert_eq!(breaker.current_failure_count(), 1);
}
