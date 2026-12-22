// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Exponential backoff restart supervision strategy configuration for typed actors.

use core::time::Duration;

use crate::logging::LogLevel;

#[cfg(test)]
#[path = "backoff_supervisor_strategy_test.rs"]
mod tests;

/// Configuration for
/// [`SupervisorStrategy::restart_with_backoff`](crate::behavior::SupervisorStrategy::restart_with_backoff).
///
/// Mirrors `org.apache.pekko.actor.typed.BackoffSupervisorStrategy`.
#[derive(Clone, Debug, PartialEq)]
pub struct BackoffSupervisorStrategy {
  min_backoff: Duration,
  max_backoff: Duration,
  random_factor: f64,
  reset_backoff_after: Duration,
  max_restarts: Option<u32>,
  stop_children: bool,
  stash_capacity: Option<usize>,
  logging_enabled: bool,
  log_level: LogLevel,
  critical_log_level: LogLevel,
  critical_log_level_after: u32,
}

impl BackoffSupervisorStrategy {
  /// Creates a backoff restart strategy with Pekko's validation and defaults.
  ///
  /// # Panics
  ///
  /// Panics if `min_backoff` is zero, `max_backoff < min_backoff`, or
  /// `random_factor` is negative or not finite. Pekko puts no upper bound on
  /// `randomFactor`: a factor of 2.0 lets a delay grow to three times the
  /// computed backoff.
  #[must_use]
  pub fn new(min_backoff: Duration, max_backoff: Duration, random_factor: f64) -> Self {
    assert!(min_backoff > Duration::ZERO, "min_backoff must be > 0");
    assert!(max_backoff >= min_backoff, "max_backoff must be >= min_backoff");
    assert!(random_factor.is_finite() && random_factor >= 0.0, "random_factor must be a non-negative finite number");
    let reset_backoff_after = min_backoff.saturating_add(max_backoff) / 2;
    Self {
      min_backoff,
      max_backoff,
      random_factor,
      reset_backoff_after,
      max_restarts: None,
      stop_children: true,
      stash_capacity: None,
      logging_enabled: true,
      log_level: LogLevel::Error,
      critical_log_level: LogLevel::Error,
      critical_log_level_after: u32::MAX,
    }
  }

  /// Sets the duration of healthy execution after which the backoff counter resets.
  ///
  /// # Panics
  ///
  /// Panics if `timeout` is zero.
  #[must_use]
  pub fn with_reset_backoff_after(mut self, timeout: Duration) -> Self {
    assert!(timeout > Duration::ZERO, "reset_backoff_after must be > 0");
    self.reset_backoff_after = timeout;
    self
  }

  /// Sets the maximum number of consecutive restarts before stopping.
  ///
  /// Passing `0` stops the actor on the first failure without restarting it.
  /// The default limit is unlimited (`None`).
  #[must_use]
  pub const fn with_max_restarts(mut self, max_restarts: u32) -> Self {
    self.max_restarts = Some(max_restarts);
    self
  }

  /// Controls whether child actors are stopped before restarting.
  #[must_use]
  pub const fn with_stop_children(mut self, enabled: bool) -> Self {
    self.stop_children = enabled;
    self
  }

  /// Overrides the capacity of the stash used during backoff and child shutdown.
  #[must_use]
  pub const fn with_stash_capacity(mut self, capacity: usize) -> Self {
    self.stash_capacity = Some(capacity);
    self
  }

  /// Enables or disables automatic failure logging by the supervisor.
  #[must_use]
  pub const fn with_logging_enabled(mut self, enabled: bool) -> Self {
    self.logging_enabled = enabled;
    self
  }

  /// Sets the [`LogLevel`] used for failures up to `critical_log_level_after`.
  #[must_use]
  pub const fn with_log_level(mut self, level: LogLevel) -> Self {
    self.log_level = level;
    self
  }

  /// Escalates the failure log level to `critical_level` once more than
  /// `after_errors` consecutive failures have occurred.
  #[must_use]
  pub const fn with_critical_log_level(mut self, critical_level: LogLevel, after_errors: u32) -> Self {
    self.critical_log_level = critical_level;
    self.critical_log_level_after = after_errors;
    self
  }

  /// Returns the minimum backoff duration.
  #[must_use]
  pub const fn min_backoff(&self) -> Duration {
    self.min_backoff
  }

  /// Returns the maximum backoff duration.
  #[must_use]
  pub const fn max_backoff(&self) -> Duration {
    self.max_backoff
  }

  /// Returns the jitter factor in `0.0..=1.0`.
  #[must_use]
  pub const fn random_factor(&self) -> f64 {
    self.random_factor
  }

  /// Returns the healthy duration after which the restart counter resets.
  #[must_use]
  pub const fn reset_backoff_after(&self) -> Duration {
    self.reset_backoff_after
  }

  /// Returns the consecutive restart limit, if any.
  #[must_use]
  pub const fn max_restarts(&self) -> Option<u32> {
    self.max_restarts
  }

  /// Returns whether child actors are stopped on restart.
  #[must_use]
  pub const fn stop_children(&self) -> bool {
    self.stop_children
  }

  /// Returns the explicit stash capacity override, if any.
  #[must_use]
  pub const fn stash_capacity(&self) -> Option<usize> {
    self.stash_capacity
  }

  /// Returns whether automatic failure logging is enabled.
  #[must_use]
  pub const fn logging_enabled(&self) -> bool {
    self.logging_enabled
  }

  /// Returns the normal failure log level.
  #[must_use]
  pub const fn log_level(&self) -> LogLevel {
    self.log_level
  }

  /// Returns the escalated failure log level.
  #[must_use]
  pub const fn critical_log_level(&self) -> LogLevel {
    self.critical_log_level
  }

  /// Returns the error count threshold after which [`Self::critical_log_level`] is used.
  #[must_use]
  pub const fn critical_log_level_after(&self) -> u32 {
    self.critical_log_level_after
  }
}
