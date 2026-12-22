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

//! Restart supervision strategy configuration for typed actors.

use core::time::Duration;

use crate::logging::LogLevel;

/// Configuration for [`SupervisorStrategy::restart`](crate::behavior::SupervisorStrategy::restart).
///
/// Mirrors `org.apache.pekko.actor.typed.RestartSupervisorStrategy`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestartSupervisorStrategy {
  max_restarts: Option<u32>,
  within_time_range: Duration,
  stop_children: bool,
  stash_capacity: Option<usize>,
  logging_enabled: bool,
  log_level: LogLevel,
}

impl RestartSupervisorStrategy {
  /// Creates a restart strategy with Pekko's defaults: unlimited restarts,
  /// `stop_children = true`, system-default stash capacity, and error logging.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      max_restarts: None,
      within_time_range: Duration::ZERO,
      stop_children: true,
      stash_capacity: None,
      logging_enabled: true,
      log_level: LogLevel::Error,
    }
  }

  /// Limits restarts to `max_nr_of_retries` within `within_time_range`.
  ///
  /// A limit of `0` stops the actor on the first failure.
  ///
  /// # Panics
  ///
  /// Panics if `within_time_range` is zero.
  #[must_use]
  pub fn with_limit(mut self, max_nr_of_retries: u32, within_time_range: Duration) -> Self {
    assert!(within_time_range > Duration::ZERO, "within_time_range must be > 0");
    self.max_restarts = Some(max_nr_of_retries);
    self.within_time_range = within_time_range;
    self
  }

  /// Controls whether child actors are stopped before restarting.
  #[must_use]
  pub const fn with_stop_children(mut self, enabled: bool) -> Self {
    self.stop_children = enabled;
    self
  }

  /// Overrides the capacity of the stash used while waiting for children to stop.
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

  /// Sets the [`LogLevel`] used when logging failures.
  #[must_use]
  pub const fn with_log_level(mut self, level: LogLevel) -> Self {
    self.log_level = level;
    self
  }

  /// Returns the configured maximum number of restarts within the window, if limited.
  #[must_use]
  pub const fn max_restarts(&self) -> Option<u32> {
    self.max_restarts
  }

  /// Returns the time window for [`Self::max_restarts`].
  #[must_use]
  pub const fn within_time_range(&self) -> Duration {
    self.within_time_range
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

  /// Returns the configured failure log level.
  #[must_use]
  pub const fn log_level(&self) -> LogLevel {
    self.log_level
  }
}

impl Default for RestartSupervisorStrategy {
  fn default() -> Self {
    Self::new()
  }
}
