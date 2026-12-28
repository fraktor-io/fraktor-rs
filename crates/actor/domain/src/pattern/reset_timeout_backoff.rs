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

//! The reset timeout of a circuit breaker and its exponential backoff.

use core::time::Duration;

/// The reset timeout an open circuit breaker waits before it lets a probe
/// call through.
///
/// Mirrors `resetTimeout`, `maxResetTimeout` and the
/// `currentResetTimeout` of `org.apache.pekko.pattern.CircuitBreaker`.
/// Entering the open state schedules the reset with the current timeout and
/// then moves it to the backed-off candidate when the candidate is below the
/// maximum (`CircuitBreaker.scala:1052-1065`). Entering the closed state
/// returns to the configured timeout (`CircuitBreaker.scala:942-945`).
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ResetTimeoutBackoff {
  reset_timeout: Duration,
  max_reset_timeout: Duration,
  current: Duration,
}

impl ResetTimeoutBackoff {
  /// Creates the backoff of a breaker configured with `reset_timeout` and
  /// `max_reset_timeout`.
  #[must_use]
  pub const fn new(reset_timeout: Duration, max_reset_timeout: Duration) -> Self {
    Self { reset_timeout, max_reset_timeout, current: reset_timeout }
  }

  /// Returns the configured reset timeout.
  #[must_use]
  pub const fn reset_timeout(&self) -> Duration {
    self.reset_timeout
  }

  /// Returns the upper bound of the reset timeout.
  #[must_use]
  pub const fn max_reset_timeout(&self) -> Duration {
    self.max_reset_timeout
  }

  /// Returns the reset timeout the next opening waits.
  #[must_use]
  pub const fn current(&self) -> Duration {
    self.current
  }

  /// Returns to the configured reset timeout, as entering the closed state does.
  pub fn reset(&mut self) {
    self.current = self.reset_timeout;
  }

  /// Moves the current reset timeout to `candidate` when the candidate is
  /// below the maximum, and keeps it otherwise.
  pub fn advance(&mut self, candidate: Duration) {
    if self.max_reset_timeout <= candidate {
      return;
    }
    self.current = candidate;
  }

  /// Returns the time left before the reset, `elapsed` after the breaker
  /// opened, measured against the current reset timeout as Pekko's
  /// `remainingDuration` does (`CircuitBreaker.scala:1025-1030`).
  #[must_use]
  pub fn remaining(&self, elapsed: Duration) -> Duration {
    self.current.saturating_sub(elapsed)
  }
}
