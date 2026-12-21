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

//! The logging settings of an actor system.

use core::time::Duration;

use crate::kernel::actor::logging::LogLevel;

/// The `pekko.loglevel` that an actor system sets on its event stream when it
/// starts.
///
/// Mirrors `ActorSystem.Settings.LogLevel`, which `LoggingBus.startDefaultLoggers`
/// applies to the system's event stream at start (`event/Logging.scala`). The
/// port has no configuration layer, so the value is handed in as a typed setup
/// value, which
/// [`ActorSystem::with_setup`](crate::kernel::actor::actor_system::ActorSystem::with_setup)
/// reads before any actor starts.
use crate::kernel::actor::setup::Setup;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LoggingSettings {
  log_level: LogLevel,
  stdout_log_level: LogLevel,
  logger_startup_timeout: Duration,
}

impl Setup for LoggingSettings {}

impl Default for LoggingSettings {
  fn default() -> Self {
    Self::defaults()
  }
}

impl LoggingSettings {
  /// Returns the settings Pekko's `reference.conf` gives by default:
  /// `pekko.loglevel = "INFO"`, `pekko.stdout-loglevel = "WARNING"` and
  /// `pekko.logger-startup-timeout = 5s` (`reference.conf:36`).
  pub const fn defaults() -> Self {
    Self {
      log_level: LogLevel::Info,
      stdout_log_level: LogLevel::Warning,
      logger_startup_timeout: Duration::from_secs(5),
    }
  }

  /// Returns a copy of these settings with `pekko.loglevel` set to `level`.
  ///
  /// [`LogLevel::Off`] turns logging off, as `pekko.loglevel = "OFF"`.
  #[must_use]
  pub const fn with_log_level(mut self, level: LogLevel) -> Self {
    self.log_level = level;
    self
  }

  /// Returns `pekko.loglevel`.
  pub const fn log_level(&self) -> LogLevel {
    self.log_level
  }

  /// Returns a copy of these settings with `pekko.stdout-loglevel` set to
  /// `level`: the level of the logger that prints to the standard output
  /// while the system starts, before the default loggers are started.
  ///
  /// [`LogLevel::Off`] turns that logger off, as `pekko.stdout-loglevel = "OFF"`.
  #[must_use]
  pub const fn with_stdout_log_level(mut self, level: LogLevel) -> Self {
    self.stdout_log_level = level;
    self
  }

  /// Returns `pekko.stdout-loglevel`.
  pub const fn stdout_log_level(&self) -> LogLevel {
    self.stdout_log_level
  }

  /// Returns a copy of these settings with `pekko.logger-startup-timeout` set
  /// to `timeout`: how long
  /// [`EventStream::start_default_loggers`](crate::kernel::event::EventStream::start_default_loggers)
  /// waits for each logger to answer `InitializeLogger`, as Pekko's
  /// `Settings.LoggerStartTimeout` (`ActorSystem.scala:438`).
  #[must_use]
  pub const fn with_logger_startup_timeout(mut self, timeout: Duration) -> Self {
    self.logger_startup_timeout = timeout;
    self
  }

  /// Returns `pekko.logger-startup-timeout`.
  pub const fn logger_startup_timeout(&self) -> Duration {
    self.logger_startup_timeout
  }
}
