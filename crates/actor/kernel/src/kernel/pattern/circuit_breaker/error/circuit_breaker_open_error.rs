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

//! The failure of a call that a circuit breaker refused.

use alloc::string::String;
use core::error::Error;
use core::fmt;
use core::time::Duration;

use crate::kernel::actor::supervision::NoStackTrace;

/// The failure of a call made while the breaker is open, or while a half-open
/// breaker already lets its probe through.
///
/// Mirrors `org.apache.pekko.pattern.CircuitBreakerOpenException`
/// (`CircuitBreaker.scala:1084-1088`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CircuitBreakerOpenError {
  remaining_duration: Duration,
  message: String,
}

impl CircuitBreakerOpenError {
  /// The message Pekko gives the exception by default.
  pub const DEFAULT_MESSAGE: &'static str = "Circuit Breaker is open; calls are failing fast";

  /// Creates the failure with the time left before the breaker lets a probe through.
  #[must_use]
  pub fn new(remaining_duration: Duration) -> Self {
    Self::with_message(remaining_duration, Self::DEFAULT_MESSAGE)
  }

  /// Creates the failure with `message`.
  #[must_use]
  pub fn with_message(remaining_duration: Duration, message: impl Into<String>) -> Self {
    Self { remaining_duration, message: message.into() }
  }

  /// Returns the time left before the breaker lets a probe through, as
  /// Pekko's `remainingDuration` computes it. A half-open breaker reports zero.
  ///
  /// It is not the time to the scheduled reset once the reset timeout backs
  /// off. Entering the open state schedules the reset with the current
  /// timeout and then moves the current timeout to the backed-off one, and
  /// the time left is read from the moved one (`CircuitBreaker.scala:1025-1030`,
  /// `:1052-1065`): a reset scheduled for 10 s whose next timeout is 20 s
  /// reports 17 s after 3 s, though the reset comes 7 s later.
  #[must_use]
  pub const fn remaining_duration(&self) -> Duration {
    self.remaining_duration
  }

  /// Returns the message.
  #[must_use]
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for CircuitBreakerOpenError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl Error for CircuitBreakerOpenError {}

impl NoStackTrace for CircuitBreakerOpenError {}
