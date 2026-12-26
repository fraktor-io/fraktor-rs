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

//! Log levels of a restart (`RestartSettings.LogSettings`, `RestartSettings.scala:94-125`).

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_stream_kernel_domain::async_time::RestartLogLevels;

use crate::kernel::attributes::LogLevelsAttribute;

/// At which level a restart is logged, and from which restart on at a more critical one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestartLogSettings {
  log_level: LogLevel,
  critical_log_level: LogLevel,
  critical_log_level_after: i32,
}

impl RestartLogSettings {
  /// Logs every restart at `log_level`, never at the critical level (`LogSettings(logLevel)`).
  #[must_use]
  pub const fn new(log_level: LogLevel) -> Self {
    Self { log_level, critical_log_level: LogLevel::Error, critical_log_level_after: i32::MAX }
  }

  /// Replaces the level that is used before the critical one (`withLogLevel`).
  #[must_use]
  pub const fn with_log_level(mut self, level: LogLevel) -> Self {
    self.log_level = level;
    self
  }

  /// Logs at `critical_level` once `after_errors` restarts have been counted (`withCriticalLogLevel`).
  #[must_use]
  pub const fn with_critical_log_level(mut self, critical_level: LogLevel, after_errors: i32) -> Self {
    self.critical_log_level = critical_level;
    self.critical_log_level_after = after_errors;
    self
  }

  /// Returns the level that is used before the critical one.
  #[must_use]
  pub const fn log_level(&self) -> LogLevel {
    self.log_level
  }

  /// Returns the critical level.
  #[must_use]
  pub const fn critical_log_level(&self) -> LogLevel {
    self.critical_log_level
  }

  /// Returns how many restarts are counted before the critical level is used.
  #[must_use]
  pub const fn critical_log_level_after(&self) -> i32 {
    self.critical_log_level_after
  }

  /// The level of the restart after `restart_count` others, which is at least as verbose as `least`.
  pub(crate) const fn level_for(self, restart_count: i32, least: LogLevel) -> LogLevel {
    let levels = RestartLogLevels::new(
      LogLevelsAttribute::level_to_kind(self.log_level),
      LogLevelsAttribute::level_to_kind(self.critical_log_level),
      self.critical_log_level_after,
    );
    LogLevelsAttribute::kind_to_level(levels.level_for(restart_count, LogLevelsAttribute::level_to_kind(least)))
  }
}

impl Default for RestartLogSettings {
  /// `LogSettings.defaultSettings`: `Warning`, and never critical.
  fn default() -> Self {
    Self::new(LogLevel::Warning)
  }
}
