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

//! Type-erased error and completion exception for a circuit breaker.

use alloc::boxed::Box;
use core::any::type_name;
use core::error::Error;
use core::fmt;

use fraktor_actor_kernel_domain::pattern::CircuitBreakerFailureClass;

const COMPLETION_EXCEPTION: &str = "java.util.concurrent.CompletionException";

/// An error whose concrete class survives type erasure, or an exception
/// wrapping the outcome of an asynchronous computation.
///
/// Return this type as a call's error if it can fail with different concrete
/// errors. The breaker compares a direct error's concrete name, or the
/// immediate cause's name for a completion exception, with its allowlist.
pub struct CircuitBreakerFailureError {
  class: CircuitBreakerFailureClass<'static>,
  cause: Option<Box<dyn Error + Send + Sync>>,
}

impl CircuitBreakerFailureError {
  /// The allowlist class of the breaker's own call timer expiration.
  ///
  /// Pekko's timer builds a concrete subclass of TimeoutException
  /// (CircuitBreaker.scala:727). A body error of type TimeoutException has
  /// its own concrete name.
  pub const TIMEOUT_CLASS: &'static str =
    "fraktor_actor_kernel::kernel::pattern::circuit_breaker::CircuitBreakerError::Timeout";

  /// Preserves the error and its concrete name for allowlist matching.
  pub fn new<E: Error + Send + Sync + 'static>(error: E) -> Self {
    Self { class: CircuitBreakerFailureClass::Direct(type_name::<E>()), cause: Some(Box::new(error)) }
  }

  /// Wraps `cause` as Pekko's `CompletionException` does. If the cause is
  /// itself a completion exception, its name is
  /// `"java.util.concurrent.CompletionException"`. A missing cause never
  /// matches the allowlist.
  pub fn completion(cause: Option<Self>) -> Self {
    let (cause_name, cause) = match cause {
      | Some(Self { class: CircuitBreakerFailureClass::Direct(name), cause }) => (Some(name), cause),
      | Some(completion) => (Some(COMPLETION_EXCEPTION), Some(Box::new(completion) as Box<dyn Error + Send + Sync>)),
      | None => (None, None),
    };
    Self { class: CircuitBreakerFailureClass::Completion(cause_name), cause }
  }

  pub(crate) const fn class(&self) -> CircuitBreakerFailureClass<'static> {
    self.class
  }
}

impl fmt::Debug for CircuitBreakerFailureError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("CircuitBreakerFailureError").field("cause", &self.cause).finish()
  }
}

impl fmt::Display for CircuitBreakerFailureError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self.cause.as_deref() {
      | Some(error) => fmt::Display::fmt(error, formatter),
      | None => formatter.write_str(COMPLETION_EXCEPTION),
    }
  }
}

impl Error for CircuitBreakerFailureError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.cause.as_deref().map(|error| error as &dyn Error)
  }
}
