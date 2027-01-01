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

use alloc::format;
use core::time::Duration;

use super::CircuitBreakerError;
use crate::kernel::{
  actor::supervision::{ActorError, FailureCause},
  pattern::circuit_breaker::error::CircuitBreakerOpenError,
  routing::TimeoutError,
};

/// The breaker raises its refusal and its timeout with `NoStackTrace` (`CircuitBreaker.scala:727`, `:1084-1088`).
/// The body's own failure is the exception that the body raised, also when that is a `TimeoutException`.
#[test]
fn only_the_failures_of_the_breaker_leave_out_the_stack_trace() {
  let late = || TimeoutError::new("late");
  let open = CircuitBreakerOpenError::new(Duration::from_secs(1));
  let marked = ActorError::from(open.clone());
  for (error, expected) in [
    (CircuitBreakerError::Open(open), true),
    (CircuitBreakerError::Timeout(late()), true),
    (CircuitBreakerError::Failed(ActorError::from(late())), false),
    (CircuitBreakerError::Panicked(ActorError::from(late())), false),
    (CircuitBreakerError::Failed(marked), true),
  ] {
    let text = format!("{error:?}");
    let failure = error.into_actor_error();
    assert!(failure.is::<TimeoutError>() || failure.is::<CircuitBreakerOpenError>(), "{text}");
    assert_eq!(FailureCause::from(failure).leaves_out_stack_trace(), expected, "{text}");
  }
}
