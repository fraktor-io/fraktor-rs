// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Severity levels for typed actor logging.

use fraktor_actor_kernel::kernel::actor::logging::LogLevel as ClassicLogLevel;

/// The severity of a typed actor log event.
///
/// Mirrors `org.slf4j.event.Level`, which `ActorContext.log`, `LoggingEvent`,
/// `LoggingTestKit`, and `CapturedLogEvent` use.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LogLevel {
  /// Error severity (`Level.ERROR`).
  Error,
  /// Warning severity (`Level.WARN`).
  Warn,
  /// Informational severity (`Level.INFO`).
  Info,
  /// Debug severity (`Level.DEBUG`).
  Debug,
  /// Trace severity (`Level.TRACE`).
  Trace,
}

impl LogLevel {
  /// Returns the numeric severity rank (`Error = 1`, `Warn = 2`, `Info = 3`,
  /// `Debug = 4`, `Trace = 5`), matching classic `LogLevel` order where a
  /// smaller number is more severe.
  pub const fn rank(self) -> u8 {
    match self {
      | Self::Error => 1,
      | Self::Warn => 2,
      | Self::Info => 3,
      | Self::Debug => 4,
      | Self::Trace => 5,
    }
  }

  /// Converts a classic stream level code (`1..=4`) into a typed [`LogLevel`].
  ///
  /// Returns `None` for `0` (`Off`) or any out-of-range code.
  pub const fn from_classic_code(code: u8) -> Option<Self> {
    match code {
      | 1 => Some(Self::Error),
      | 2 => Some(Self::Warn),
      | 3 => Some(Self::Info),
      | 4 => Some(Self::Debug),
      | _ => None,
    }
  }

  /// Converts a typed [`LogLevel`] into a classic stream level code (`1..=4`).
  ///
  /// Returns `None` for [`LogLevel::Trace`], which has no classic counterpart.
  pub const fn to_classic_code(self) -> Option<u8> {
    match self {
      | Self::Error => Some(1),
      | Self::Warn => Some(2),
      | Self::Info => Some(3),
      | Self::Debug => Some(4),
      | Self::Trace => None,
    }
  }

  /// Converts a classic kernel [`ClassicLogLevel`] into a typed [`LogLevel`].
  ///
  /// Returns `None` for [`ClassicLogLevel::Off`], which no event carries.
  pub const fn from_classic(level: ClassicLogLevel) -> Option<Self> {
    match level {
      | ClassicLogLevel::Off => None,
      | ClassicLogLevel::Error => Some(Self::Error),
      | ClassicLogLevel::Warning => Some(Self::Warn),
      | ClassicLogLevel::Info => Some(Self::Info),
      | ClassicLogLevel::Debug => Some(Self::Debug),
    }
  }

  /// Converts a typed [`LogLevel`] into a classic kernel [`ClassicLogLevel`].
  ///
  /// Returns `None` for [`LogLevel::Trace`], which classic `Logging` does not
  /// define.
  pub const fn to_classic(self) -> Option<ClassicLogLevel> {
    match self {
      | Self::Error => Some(ClassicLogLevel::Error),
      | Self::Warn => Some(ClassicLogLevel::Warning),
      | Self::Info => Some(ClassicLogLevel::Info),
      | Self::Debug => Some(ClassicLogLevel::Debug),
      | Self::Trace => None,
    }
  }

  /// Returns whether `self` is enabled when the classic event stream is set to
  /// `stream_level_code` (`0 = Off`, `1 = Error`, `2 = Warning`, `3 = Info`,
  /// `4 = Debug`).
  ///
  /// Classic `EventStream` has no `Trace` threshold, so typed `Trace` is
  /// enabled when `Debug` (`4`) is enabled and suppressed at every less verbose
  /// setting.
  pub const fn is_enabled_for_classic_level_code(self, stream_level_code: u8) -> bool {
    if stream_level_code == 0 || stream_level_code > 4 {
      return false;
    }
    match self {
      | Self::Error => stream_level_code >= 1,
      | Self::Warn => stream_level_code >= 2,
      | Self::Info => stream_level_code >= 3,
      | Self::Debug => stream_level_code >= 4,
      | Self::Trace => stream_level_code >= 4,
    }
  }

  /// Returns whether an event at level `self` matches `filter_level`.
  ///
  /// Mirrors `LoggingTestKitImpl.matches`'s `logLevel.forall(_ == event.level)`.
  pub const fn matches_filter(self, filter_level: Option<Self>) -> bool {
    match filter_level {
      | None => true,
      | Some(expected) => self.rank() == expected.rank(),
    }
  }

  /// Returns whether a real-system typed log event at level `self` preserves an
  /// attached [`FailureCause`](fraktor_actor_kernel::kernel::actor::supervision::FailureCause).
  pub const fn keeps_cause(self) -> bool {
    match self {
      | Self::Error | Self::Warn | Self::Trace => true,
      | Self::Info | Self::Debug => false,
    }
  }
}
