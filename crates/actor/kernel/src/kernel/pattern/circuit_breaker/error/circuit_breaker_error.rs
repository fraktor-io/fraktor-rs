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

//! Why a call through a circuit breaker failed.

#[cfg(test)]
#[path = "circuit_breaker_error_test.rs"]
mod tests;

use core::error::Error;
use core::fmt;

use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::pattern::circuit_breaker::error::{CircuitBreakerOpenError, CircuitBreakerRefusal};
use crate::kernel::routing::TimeoutError;

/// The failure of a call through a circuit breaker.
///
/// A Pekko call fails its future with `CircuitBreakerOpenException`, with the
/// breaker's `TimeoutException`, or with the body's own exception, and throws
/// the scheduler's exception when the scheduler refuses its call timer, or the
/// executor's when it does not take a breaker-open listener. The body's
/// exception is [`Failed`](Self::Failed) when the body returns it and
/// [`Panicked`](Self::Panicked) when the body raises it.
///
/// An actor that fails with this error raises
/// [`into_actor_error`](Self::into_actor_error), which is the exception that Pekko's
/// future fails with. The `?` operator keeps this enum as the failure, and a logger
/// prints it with a stack trace.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum CircuitBreakerError<E> {
  /// The breaker refused the call.
  Open(CircuitBreakerOpenError),
  /// The call did not complete within the call timeout.
  Timeout(TimeoutError),
  /// The body failed.
  Failed(E),
  /// The body panicked, on a host that catches panics. Two panics are equal
  /// when they are the same instance, as Pekko's `Throwable`s are.
  Panicked(ActorError),
  /// The scheduler refused the call timer, so the body never ran.
  Unscheduled(ScheduleError),
  /// The breaker refused the call, and its executor did not take a listener of
  /// that. Pekko throws the executor's exception in place of the
  /// `CircuitBreakerOpenException` (`CircuitBreaker.scala:966-974`, `:1015-1018`).
  Refused(CircuitBreakerRefusal),
}

impl<E> CircuitBreakerError<E> {
  /// Returns the refusal, if the breaker refused the call.
  #[must_use]
  pub const fn as_open(&self) -> Option<&CircuitBreakerOpenError> {
    match self {
      | Self::Open(open) => Some(open),
      | _ => None,
    }
  }

  /// Returns whether the call timed out.
  #[must_use]
  pub const fn is_timeout(&self) -> bool {
    matches!(self, Self::Timeout(_))
  }

  /// Returns the failure the body returned, if it returned one.
  #[must_use]
  pub const fn as_failed(&self) -> Option<&E> {
    match self {
      | Self::Failed(error) => Some(error),
      | _ => None,
    }
  }

  /// Returns the failure the body raised as a panic, if it raised one.
  #[must_use]
  pub const fn as_panicked(&self) -> Option<&ActorError> {
    match self {
      | Self::Panicked(error) => Some(error),
      | _ => None,
    }
  }
}

impl<E: Into<ActorError>> CircuitBreakerError<E> {
  /// Returns the failure by itself, as the future of a Pekko call fails with it.
  ///
  /// The refusal and the timeout of the breaker are `NoStackTrace`
  /// (`CircuitBreaker.scala:727`, `:1084-1088`), so a logger prints no stack trace of
  /// them. A [`TimeoutError`] that the body failed with has one.
  pub fn into_actor_error(self) -> ActorError {
    match self {
      | Self::Open(open) => ActorError::no_stack_trace(open),
      | Self::Timeout(timeout) => ActorError::marked(timeout),
      | Self::Failed(error) => error.into(),
      | Self::Panicked(error) => error,
      | Self::Unscheduled(error) => error.into(),
      | Self::Refused(refusal) => refusal.into_cause(),
    }
  }
}

impl<E: fmt::Display> fmt::Display for CircuitBreakerError<E> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Open(open) => fmt::Display::fmt(open, formatter),
      | Self::Timeout(timeout) => fmt::Display::fmt(timeout, formatter),
      | Self::Failed(error) => fmt::Display::fmt(error, formatter),
      | Self::Panicked(error) => fmt::Display::fmt(error, formatter),
      | Self::Unscheduled(error) => fmt::Display::fmt(error, formatter),
      | Self::Refused(refusal) => fmt::Display::fmt(refusal, formatter),
    }
  }
}

impl<E: fmt::Debug + fmt::Display> Error for CircuitBreakerError<E> {}
