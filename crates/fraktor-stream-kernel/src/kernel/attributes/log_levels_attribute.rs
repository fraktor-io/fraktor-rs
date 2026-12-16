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

//! Per-event log levels attribute (`Attributes.LogLevels`, `Attributes.scala:447,700-725`).

use core::any::Any;

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_stream_kernel_domain::actor_interop::{LogLevelKind, LogLevelsPolicy};

use super::Attribute;

/// Configures the log levels used by `log` and `log_with_marker` operators
/// (`Attributes.LogLevels`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogLevelsAttribute {
  on_element: LogLevel,
  on_finish: LogLevel,
  on_failure: LogLevel,
}

impl LogLevelsAttribute {
  /// Disables logging for an event (`Attributes.LogLevels.Off`).
  pub const OFF: LogLevel = LogLevel::Off;

  /// Creates a log levels attribute for element, finish, and failure events.
  #[must_use]
  pub const fn new(on_element: LogLevel, on_finish: LogLevel, on_failure: LogLevel) -> Self {
    Self { on_element, on_finish, on_failure }
  }

  /// Returns Pekko's `DefaultLogLevels` (`Debug` on element and finish, `Error` on failure).
  #[must_use]
  pub const fn defaults() -> Self {
    Self { on_element: LogLevel::Debug, on_finish: LogLevel::Debug, on_failure: LogLevel::Error }
  }

  /// Returns the configured element log level.
  #[must_use]
  pub const fn on_element(&self) -> LogLevel {
    self.on_element
  }

  /// Returns the configured finish (upstream completion / downstream cancellation) log level.
  #[must_use]
  pub const fn on_finish(&self) -> LogLevel {
    self.on_finish
  }

  /// Returns the configured upstream failure log level.
  #[must_use]
  pub const fn on_failure(&self) -> LogLevel {
    self.on_failure
  }

  /// Converts this attribute into the pure Lean-verified [`LogLevelsPolicy`].
  #[must_use]
  pub const fn to_policy(&self) -> LogLevelsPolicy {
    LogLevelsPolicy::new(
      Self::level_to_kind(self.on_element),
      Self::level_to_kind(self.on_finish),
      Self::level_to_kind(self.on_failure),
    )
  }

  /// Maps a kernel [`LogLevel`] to the pure domain [`LogLevelKind`].
  #[must_use]
  pub const fn level_to_kind(level: LogLevel) -> LogLevelKind {
    match level {
      | LogLevel::Off => LogLevelKind::Off,
      | LogLevel::Error => LogLevelKind::Error,
      | LogLevel::Warning => LogLevelKind::Warning,
      | LogLevel::Info => LogLevelKind::Info,
      | LogLevel::Debug => LogLevelKind::Debug,
    }
  }

  /// Maps a pure domain [`LogLevelKind`] back to a kernel [`LogLevel`].
  #[must_use]
  pub const fn kind_to_level(kind: LogLevelKind) -> LogLevel {
    match kind {
      | LogLevelKind::Off => LogLevel::Off,
      | LogLevelKind::Error => LogLevel::Error,
      | LogLevelKind::Warning => LogLevel::Warning,
      | LogLevelKind::Info => LogLevel::Info,
      | LogLevelKind::Debug => LogLevel::Debug,
    }
  }
}

impl Default for LogLevelsAttribute {
  fn default() -> Self {
    Self::defaults()
  }
}

impl Attribute for LogLevelsAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }
}
