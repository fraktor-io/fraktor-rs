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

//! The level of a log event.

use crate::kernel::actor::logging::{Debug, Error, Info, LogLevel, Warning};
use crate::kernel::event::EventClass;

#[cfg(test)]
#[path = "event_log_level_test.rs"]
mod tests;

/// The level of a log event, which is never `OFF`.
///
/// Mirrors `org.apache.pekko.event.Logging.AllLogLevels`: the `ErrorLevel`,
/// `WarningLevel`, `InfoLevel`, and `DebugLevel` values. [`LogLevel`] is the
/// setting of a stream or a logger, and it adds [`LogLevel::Off`]. Pekko uses
/// one type for both, so `Logging.classFor` and `LogEvent.apply` throw
/// `IllegalArgumentException` for `OffLevel`. Here no value names that case.
///
/// Compare a level with a setting through `LogLevel::from(level)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventLogLevel {
  /// An error event.
  Error,
  /// A warning event.
  Warning,
  /// An informational event.
  Info,
  /// A debug event.
  Debug,
}

impl EventLogLevel {
  /// Returns the channel that carries the events of this level.
  ///
  /// The stream subscribes a logger to one channel per level, and a logger
  /// that listens to this level receives the events published on this channel.
  ///
  /// Mirrors `Logging.classFor`.
  pub fn event_class(self) -> EventClass {
    match self {
      | Self::Error => EventClass::of::<Error>(),
      | Self::Warning => EventClass::of::<Warning>(),
      | Self::Info => EventClass::of::<Info>(),
      | Self::Debug => EventClass::of::<Debug>(),
    }
  }
}

impl From<EventLogLevel> for LogLevel {
  /// Returns the setting that accepts events of `level` and of every more
  /// severe level.
  fn from(level: EventLogLevel) -> Self {
    match level {
      | EventLogLevel::Error => Self::Error,
      | EventLogLevel::Warning => Self::Warning,
      | EventLogLevel::Info => Self::Info,
      | EventLogLevel::Debug => Self::Debug,
    }
  }
}
