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

use core::error::Error;
use core::fmt;

use super::CircuitBreakerOpenException;
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::routing::TimeoutException;

/// The failure of a call through a circuit breaker.
///
/// A Pekko call fails its future with `CircuitBreakerOpenException`, with the
/// breaker's `TimeoutException`, or with the body's own exception, and throws
/// the scheduler's exception when the scheduler refuses its call timer; the
/// four are the variants here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CircuitBreakerError<E> {
  /// The breaker refused the call.
  Open(CircuitBreakerOpenException),
  /// The call did not complete within the call timeout.
  Timeout(TimeoutException),
  /// The body failed.
  Failed(E),
  /// The scheduler refused the call timer, so the body never ran.
  Unscheduled(ScheduleError),
}

impl<E> CircuitBreakerError<E> {
  /// Returns the refusal, if the breaker refused the call.
  #[must_use]
  pub const fn as_open(&self) -> Option<&CircuitBreakerOpenException> {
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

  /// Returns the body's failure, if the body failed.
  #[must_use]
  pub const fn as_failed(&self) -> Option<&E> {
    match self {
      | Self::Failed(error) => Some(error),
      | _ => None,
    }
  }
}

impl<E: fmt::Display> fmt::Display for CircuitBreakerError<E> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Open(open) => fmt::Display::fmt(open, formatter),
      | Self::Timeout(timeout) => fmt::Display::fmt(timeout, formatter),
      | Self::Failed(error) => fmt::Display::fmt(error, formatter),
      | Self::Unscheduled(error) => fmt::Display::fmt(error, formatter),
    }
  }
}

impl<E: fmt::Debug + fmt::Display> Error for CircuitBreakerError<E> {}
