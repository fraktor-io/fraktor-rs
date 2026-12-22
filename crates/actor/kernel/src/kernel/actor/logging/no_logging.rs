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

//! The no-op logger that discards every log call without an event stream.

#[cfg(test)]
#[path = "no_logging_test.rs"]
mod tests;

use core::fmt::{Debug, Display};

use crate::kernel::actor::logging::{empty_mdc, LogLevel, Mdc};
use crate::kernel::sync::Arc;

/// A logger that disables every log level and discards every log call.
///
/// Mirrors `org.apache.pekko.event.NoLogging` (`event/Logging.scala:2058-2077`):
/// it requires no [`EventStream`](crate::kernel::event::EventStream), reports
/// `false` for every level check, carries an empty diagnostic context, and
/// performs no formatting or event publication on any logging call.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash)]
pub struct NoLogging;

impl NoLogging {
  /// Returns the [`NoLogging`] instance.
  ///
  /// Mirrors `org.apache.pekko.event.NoLogging.getInstance`
  /// (`event/Logging.scala:2064`).
  #[must_use]
  pub const fn instance() -> Self {
    Self
  }

  /// Returns `false` for every log level.
  ///
  /// Mirrors `LoggingAdapter.isEnabled` on `NoLogging`.
  #[must_use]
  pub const fn is_enabled(&self, _level: LogLevel) -> bool {
    false
  }

  /// Always returns `false`, mirroring `NoLogging.isErrorEnabled`.
  #[must_use]
  pub const fn is_error_enabled(&self) -> bool {
    false
  }

  /// Always returns `false`, mirroring `NoLogging.isWarningEnabled`.
  #[must_use]
  pub const fn is_warning_enabled(&self) -> bool {
    false
  }

  /// Always returns `false`, mirroring `NoLogging.isInfoEnabled`.
  #[must_use]
  pub const fn is_info_enabled(&self) -> bool {
    false
  }

  /// Always returns `false`, mirroring `NoLogging.isDebugEnabled`.
  #[must_use]
  pub const fn is_debug_enabled(&self) -> bool {
    false
  }

  /// Returns the empty diagnostic context, mirroring `LoggingAdapter.mdc`.
  #[must_use]
  pub fn mdc(&self) -> Mdc {
    empty_mdc()
  }

  /// Discards a log call at `level` without formatting `template` or `args`.
  ///
  /// Mirrors `LoggingAdapter.log` on `NoLogging`.
  pub fn log<A: Display>(&self, _level: LogLevel, _template: &str, _args: &[A]) {}

  /// Discards an error log call with `cause` without formatting `cause`,
  /// `template`, or `args`.
  ///
  /// Mirrors `NoLogging.notifyError(cause, message)`.
  pub fn error<C, A>(&self, _cause: Arc<C>, _template: &str, _args: &[A])
  where
    C: Debug + Display + Send + Sync + 'static,
    A: Display,
  {
  }

  /// Discards a warning log call without formatting `template` or `args`.
  ///
  /// Mirrors `NoLogging.notifyWarning(message)`.
  pub fn warning<A: Display>(&self, _template: &str, _args: &[A]) {}

  /// Discards a warning log call with `cause` without formatting `cause`,
  /// `template`, or `args`.
  ///
  /// Mirrors `NoLogging.notifyWarning(cause, message)`.
  pub fn warning_with_cause<C, A>(&self, _cause: Arc<C>, _template: &str, _args: &[A])
  where
    C: Debug + Display + Send + Sync + 'static,
    A: Display,
  {
  }

  /// Discards an info log call without formatting `template` or `args`.
  ///
  /// Mirrors `NoLogging.notifyInfo(message)`.
  pub fn info<A: Display>(&self, _template: &str, _args: &[A]) {}

  /// Discards a debug log call without formatting `template` or `args`.
  ///
  /// Mirrors `NoLogging.notifyDebug(message)`.
  pub fn debug<A: Display>(&self, _template: &str, _args: &[A]) {}
}
