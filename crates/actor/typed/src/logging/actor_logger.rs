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

//! Object-safe logger trait for typed actor contexts.

use alloc::{collections::BTreeMap, string::String};

use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};

use crate::logging::LogLevel;

/// Logger exposed by [`ActorContext::log`](crate::context::ActorContext::log).
///
/// Mirrors the `org.slf4j.Logger` surface used by typed behaviors while
/// remaining `no_std` and object-safe.
pub trait ActorLogger {
  /// Records a log entry at `level` with `message`, optional `cause`, and
  /// optional `marker` name.
  fn log(&self, level: LogLevel, message: &str, cause: Option<FailureCause>, marker: Option<&str>);

  /// Returns whether `level` is enabled on this logger.
  fn is_enabled(&self, _level: LogLevel) -> bool {
    true
  }

  /// Returns `error` with the type name and the text the actor's system
  /// gives its panic payload, or `None` when this logger cannot describe it.
  #[doc(hidden)]
  fn describe_failure(&self, _error: &ActorError) -> Option<ActorError> {
    None
  }

  /// Adds per-message or static MDC entries to the ones this logger has; a
  /// repeated key takes the new value.
  #[doc(hidden)]
  fn set_mdc(&self, _mdc: &BTreeMap<String, String>) {}

  /// Clears MDC entries set by [`Self::set_mdc`].
  #[doc(hidden)]
  fn clear_mdc(&self) {}
}

impl dyn ActorLogger + '_ {
  /// Logs `message` at [`LogLevel::Error`].
  pub fn error(&self, message: &str) {
    self.log(LogLevel::Error, message, None, None);
  }

  /// Logs `message` with `cause` at [`LogLevel::Error`].
  pub fn error_with_cause(&self, message: &str, cause: FailureCause) {
    self.log(LogLevel::Error, message, Some(cause), None);
  }

  /// Logs `message` at [`LogLevel::Warn`].
  pub fn warn(&self, message: &str) {
    self.log(LogLevel::Warn, message, None, None);
  }

  /// Logs `message` with `cause` at [`LogLevel::Warn`].
  pub fn warn_with_cause(&self, message: &str, cause: FailureCause) {
    self.log(LogLevel::Warn, message, Some(cause), None);
  }

  /// Logs `message` at [`LogLevel::Info`].
  pub fn info(&self, message: &str) {
    self.log(LogLevel::Info, message, None, None);
  }

  /// Logs `message` at [`LogLevel::Debug`].
  pub fn debug(&self, message: &str) {
    self.log(LogLevel::Debug, message, None, None);
  }

  /// Logs `message` at [`LogLevel::Trace`].
  pub fn trace(&self, message: &str) {
    self.log(LogLevel::Trace, message, None, None);
  }

  /// Logs `message` with `marker` at `level`.
  pub fn log_with_marker(&self, level: LogLevel, marker: &str, message: &str) {
    self.log(level, message, None, Some(marker));
  }
}
