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

//! Logging options for [`Behaviors::log_messages_with_options`](crate::behavior::Behaviors::log_messages_with_options).

use alloc::sync::Arc;
use core::fmt;

use crate::logging::{ActorLogger, LogLevel};

/// Logging options when using [`Behaviors::log_messages_with_options`](crate::behavior::Behaviors::log_messages_with_options).
///
/// Mirrors `org.apache.pekko.actor.typed.LogOptions` (`LogOptions.scala:28-95`).
/// Defaults to `enabled = true`, `level = LogLevel::Debug`, and no custom
/// logger (so the actor's own context logger is used).
#[derive(Clone)]
pub struct LogOptions {
  enabled: bool,
  level: LogLevel,
  logger: Option<Arc<dyn ActorLogger + Send + Sync>>,
}

impl LogOptions {
  /// Creates a new [`LogOptions`] with defaults: enabled, [`LogLevel::Debug`],
  /// and no custom logger.
  ///
  /// Mirrors `LogOptions.apply()` / `LogOptions.create()`.
  #[must_use]
  pub const fn new() -> Self {
    Self { enabled: true, level: LogLevel::Debug, logger: None }
  }

  /// Controls whether messages and signals are logged.
  ///
  /// Mirrors `LogOptions.withEnabled`.
  #[must_use]
  pub fn with_enabled(mut self, enabled: bool) -> Self {
    self.enabled = enabled;
    self
  }

  /// Sets the [`LogLevel`] to use when logging messages and signals.
  ///
  /// Mirrors `LogOptions.withLevel`.
  #[must_use]
  pub fn with_level(mut self, level: LogLevel) -> Self {
    self.level = level;
    self
  }

  /// Sets a custom [`ActorLogger`] to use instead of the actor context's logger.
  ///
  /// Mirrors `LogOptions.withLogger`.
  #[must_use]
  pub fn with_logger(mut self, logger: Arc<dyn ActorLogger + Send + Sync>) -> Self {
    self.logger = Some(logger);
    self
  }

  /// Returns whether message and signal logging is enabled.
  ///
  /// Mirrors `LogOptions.enabled`.
  #[must_use]
  pub const fn enabled(&self) -> bool {
    self.enabled
  }

  /// Returns the [`LogLevel`] used when logging.
  ///
  /// Mirrors `LogOptions.level`.
  #[must_use]
  pub const fn level(&self) -> LogLevel {
    self.level
  }

  /// Returns the custom logger if one was configured.
  ///
  /// Mirrors `LogOptions.logger`.
  #[must_use]
  pub fn logger(&self) -> Option<&Arc<dyn ActorLogger + Send + Sync>> {
    self.logger.as_ref()
  }
}

impl Default for LogOptions {
  fn default() -> Self {
    Self::new()
  }
}

impl PartialEq for LogOptions {
  fn eq(&self, other: &Self) -> bool {
    let same_logger = match (&self.logger, &other.logger) {
      | (None, None) => true,
      | (Some(lhs), Some(rhs)) => Arc::ptr_eq(lhs, rhs),
      | _ => false,
    };
    self.enabled == other.enabled && self.level == other.level && same_logger
  }
}

impl Eq for LogOptions {}

impl fmt::Debug for LogOptions {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("LogOptions")
      .field("enabled", &self.enabled)
      .field("level", &self.level)
      .field("logger", &self.logger.as_ref().map(|_| "<ActorLogger>"))
      .finish()
  }
}
