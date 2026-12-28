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

//! Supervision strategies for typed actors.

use core::time::Duration;

use crate::{
  behavior::{BackoffSupervisorStrategy, RestartSupervisorStrategy},
  logging::LogLevel,
};

/// Defines how [`Behaviors::supervise`](crate::behavior::Behaviors::supervise)
/// handles a matching failure.
///
/// Mirrors `org.apache.pekko.actor.typed.SupervisorStrategy`.
#[derive(Clone, Debug, PartialEq)]
pub struct SupervisorStrategy {
  kind: StrategyKind,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum StrategyKind {
  Resume { logging_enabled: bool, log_level: LogLevel },
  Stop { logging_enabled: bool, log_level: LogLevel },
  Restart(RestartSupervisorStrategy),
  Backoff(BackoffSupervisorStrategy),
}

impl SupervisorStrategy {
  /// Resumes processing subsequent messages using the current behavior.
  ///
  /// Mirrors `SupervisorStrategy.resume`.
  #[must_use]
  pub const fn resume() -> Self {
    Self { kind: StrategyKind::Resume { logging_enabled: true, log_level: LogLevel::Error } }
  }

  /// Stops the actor on failure.
  ///
  /// Mirrors `SupervisorStrategy.stop`.
  #[must_use]
  pub const fn stop() -> Self {
    Self { kind: StrategyKind::Stop { logging_enabled: true, log_level: LogLevel::Error } }
  }

  /// Restarts the actor by re-evaluating its initial behavior.
  ///
  /// Mirrors `SupervisorStrategy.restart`.
  #[must_use]
  pub const fn restart() -> RestartSupervisorStrategy {
    RestartSupervisorStrategy::new()
  }

  /// Restarts the actor with exponential backoff between `min_backoff` and
  /// `max_backoff`.
  ///
  /// Mirrors `SupervisorStrategy.restartWithBackoff`.
  #[must_use]
  pub fn restart_with_backoff(
    min_backoff: Duration,
    max_backoff: Duration,
    random_factor: f64,
  ) -> BackoffSupervisorStrategy {
    BackoffSupervisorStrategy::new(min_backoff, max_backoff, random_factor)
  }

  /// Returns whether automatic failure logging is enabled.
  #[must_use]
  pub const fn logging_enabled(&self) -> bool {
    match &self.kind {
      | StrategyKind::Resume { logging_enabled, .. } | StrategyKind::Stop { logging_enabled, .. } => *logging_enabled,
      | StrategyKind::Restart(strategy) => strategy.logging_enabled(),
      | StrategyKind::Backoff(strategy) => strategy.logging_enabled(),
    }
  }

  /// Returns the configured failure log level.
  #[must_use]
  pub const fn log_level(&self) -> LogLevel {
    match &self.kind {
      | StrategyKind::Resume { log_level, .. } | StrategyKind::Stop { log_level, .. } => *log_level,
      | StrategyKind::Restart(strategy) => strategy.log_level(),
      | StrategyKind::Backoff(strategy) => strategy.log_level(),
    }
  }

  /// Enables or disables automatic failure logging.
  #[must_use]
  pub fn with_logging_enabled(self, enabled: bool) -> Self {
    let kind = match self.kind {
      | StrategyKind::Resume { log_level, .. } => StrategyKind::Resume { logging_enabled: enabled, log_level },
      | StrategyKind::Stop { log_level, .. } => StrategyKind::Stop { logging_enabled: enabled, log_level },
      | StrategyKind::Restart(strategy) => StrategyKind::Restart(strategy.with_logging_enabled(enabled)),
      | StrategyKind::Backoff(strategy) => StrategyKind::Backoff(strategy.with_logging_enabled(enabled)),
    };
    Self { kind }
  }

  /// Sets the failure [`LogLevel`].
  #[must_use]
  pub fn with_log_level(self, level: LogLevel) -> Self {
    let kind = match self.kind {
      | StrategyKind::Resume { logging_enabled, .. } => StrategyKind::Resume { logging_enabled, log_level: level },
      | StrategyKind::Stop { logging_enabled, .. } => StrategyKind::Stop { logging_enabled, log_level: level },
      | StrategyKind::Restart(strategy) => StrategyKind::Restart(strategy.with_log_level(level)),
      | StrategyKind::Backoff(strategy) => StrategyKind::Backoff(strategy.with_log_level(level)),
    };
    Self { kind }
  }

  pub(crate) fn into_kind(self) -> StrategyKind {
    self.kind
  }
}

impl From<RestartSupervisorStrategy> for SupervisorStrategy {
  fn from(strategy: RestartSupervisorStrategy) -> Self {
    Self { kind: StrategyKind::Restart(strategy) }
  }
}

impl From<BackoffSupervisorStrategy> for SupervisorStrategy {
  fn from(strategy: BackoffSupervisorStrategy) -> Self {
    Self { kind: StrategyKind::Backoff(strategy) }
  }
}
