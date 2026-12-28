// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Extension methods for template-formatted logging on [`ActorLogger`].

use alloc::string::{String, ToString};
use core::fmt;

use crate::logging::{ActorLogger, LogLevel};

/// Formats `template` by replacing `{}` placeholders left-to-right with `args`.
fn format_template(template: &str, args: &[&dyn fmt::Display]) -> String {
  let mut out = String::with_capacity(template.len());
  let mut rest = template;
  for arg in args {
    if let Some(pos) = rest.find("{}") {
      out.push_str(&rest[..pos]);
      out.push_str(&arg.to_string());
      rest = &rest[pos + 2..];
    } else {
      break;
    }
  }
  out.push_str(rest);
  out
}

/// Extension methods on [`ActorLogger`] for `{}`-template formatting with two
/// or variadic arguments.
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.LoggerOps`
/// (`scaladsl/package.scala:25-397`). Each method short-circuits when the
/// target [`LogLevel`] is disabled so no formatting occurs.
pub trait LoggerOps: ActorLogger {
  /// Logs a formatted message with 2 arguments at [`LogLevel::Trace`].
  ///
  /// Mirrors `LoggerOps.trace2`.
  fn trace2<A: fmt::Display, B: fmt::Display>(&self, template: &str, arg1: A, arg2: B) {
    self.trace_n(template, &[&arg1, &arg2]);
  }

  /// Logs a formatted message with 2 arguments at [`LogLevel::Debug`].
  ///
  /// Mirrors `LoggerOps.debug2`.
  fn debug2<A: fmt::Display, B: fmt::Display>(&self, template: &str, arg1: A, arg2: B) {
    self.debug_n(template, &[&arg1, &arg2]);
  }

  /// Logs a formatted message with 2 arguments at [`LogLevel::Info`].
  ///
  /// Mirrors `LoggerOps.info2`.
  fn info2<A: fmt::Display, B: fmt::Display>(&self, template: &str, arg1: A, arg2: B) {
    self.info_n(template, &[&arg1, &arg2]);
  }

  /// Logs a formatted message with 2 arguments at [`LogLevel::Warn`].
  ///
  /// Mirrors `LoggerOps.warn2`.
  fn warn2<A: fmt::Display, B: fmt::Display>(&self, template: &str, arg1: A, arg2: B) {
    self.warn_n(template, &[&arg1, &arg2]);
  }

  /// Logs a formatted message with 2 arguments at [`LogLevel::Error`].
  ///
  /// Mirrors `LoggerOps.error2`.
  fn error2<A: fmt::Display, B: fmt::Display>(&self, template: &str, arg1: A, arg2: B) {
    self.error_n(template, &[&arg1, &arg2]);
  }

  /// Logs a formatted message with variadic arguments at [`LogLevel::Trace`].
  ///
  /// Mirrors `LoggerOps.traceN`.
  fn trace_n(&self, template: &str, args: &[&dyn fmt::Display]) {
    if self.is_enabled(LogLevel::Trace) {
      self.log(LogLevel::Trace, &format_template(template, args), None, None);
    }
  }

  /// Logs a formatted message with variadic arguments at [`LogLevel::Debug`].
  ///
  /// Mirrors `LoggerOps.debugN`.
  fn debug_n(&self, template: &str, args: &[&dyn fmt::Display]) {
    if self.is_enabled(LogLevel::Debug) {
      self.log(LogLevel::Debug, &format_template(template, args), None, None);
    }
  }

  /// Logs a formatted message with variadic arguments at [`LogLevel::Info`].
  ///
  /// Mirrors `LoggerOps.infoN`.
  fn info_n(&self, template: &str, args: &[&dyn fmt::Display]) {
    if self.is_enabled(LogLevel::Info) {
      self.log(LogLevel::Info, &format_template(template, args), None, None);
    }
  }

  /// Logs a formatted message with variadic arguments at [`LogLevel::Warn`].
  ///
  /// Mirrors `LoggerOps.warnN`.
  fn warn_n(&self, template: &str, args: &[&dyn fmt::Display]) {
    if self.is_enabled(LogLevel::Warn) {
      self.log(LogLevel::Warn, &format_template(template, args), None, None);
    }
  }

  /// Logs a formatted message with variadic arguments at [`LogLevel::Error`].
  ///
  /// Mirrors `LoggerOps.errorN`.
  fn error_n(&self, template: &str, args: &[&dyn fmt::Display]) {
    if self.is_enabled(LogLevel::Error) {
      self.log(LogLevel::Error, &format_template(template, args), None, None);
    }
  }
}

impl<L: ActorLogger + ?Sized> LoggerOps for L {}
