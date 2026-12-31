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
// Scala (https://www.scala-lang.org)
//
// Copyright EPFL and Lightbend, Inc.
//
// Licensed under Apache License 2.0
// (http://www.apache.org/licenses/LICENSE-2.0).
//
// See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The line format of a logger that prints to standard output.

use alloc::borrow::Cow;
use alloc::format;
use alloc::string::String;
use core::iter;

use fraktor_actor_domain::event::LoggedCause;

use crate::kernel::actor::logging::event_origin::{context_tag, uptime_text};
use crate::kernel::actor::logging::{LogEvent, LogLevel, Mdc};
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::text::helpers;

/// Prints log events as lines in Pekko's standard output format.
///
/// Mirrors `org.apache.pekko.event.Logging.StdOutLogger`. Every line is
///
/// `[LEVEL] [<marker>][<timestamp>] [<thread>] [<source>]<mdc> <message>`
///
/// where the marker part is present only for an event with a marker, and an
/// error with a cause appends the cause. The format methods have the
/// original's behaviour as their default. An event made on a host that cannot
/// name the thread has the tag `ctx-<id>` of its execution context there. The
/// kernel has no standard output,
/// so the implementor gives [`println`](Self::println), which Pekko's trait
/// takes from `Console.out`.
pub trait StdOutLogger {
  /// Writes `line` and a line break, as Scala's `println` writes to
  /// `Console.out`.
  fn println(&self, line: &str);

  /// Returns the time `event` was made at, as `MM/dd/yyyy HH:mm:ss.SSS` in
  /// the host's time zone.
  ///
  /// Mirrors `StdOutLogger.timestamp` (`Helpers.timestamp(event.timestamp)`).
  /// An event made on a host without a wall clock has the host's uptime, as
  /// `+<seconds>.<milliseconds>`. The text is empty when the host had no clock
  /// at all.
  fn timestamp(&self, event: &dyn LogEvent) -> String {
    match event.timestamp() {
      | Some(millis) => helpers::timestamp(millis),
      | None => event.uptime().map_or_else(String::new, uptime_text),
    }
  }

  /// Prints `event` in the format of its level.
  ///
  /// Mirrors `StdOutLogger.print`. Pekko's `print` also takes an object that
  /// is not a log event and prints a warning about it; the port's parameter
  /// is a log event, so that case cannot arise.
  fn print(&self, event: &dyn LogEvent) {
    match event.level() {
      | LogLevel::Error => self.error(event),
      | LogLevel::Warning => self.warning(event),
      | LogLevel::Info => self.info(event),
      | LogLevel::Debug => self.debug(event),
      | LogLevel::Off => {},
    }
  }

  /// Prints an error event, with its cause when it has one.
  ///
  /// Mirrors `StdOutLogger.error`.
  fn error(&self, event: &dyn LogEvent) {
    let mut line = line("ERROR", &self.timestamp(event), event);
    line.push_str(&stack_trace_for(event));
    self.println(&line);
  }

  /// Prints a warning event. Mirrors `StdOutLogger.warning`.
  fn warning(&self, event: &dyn LogEvent) {
    self.println(&line("WARN", &self.timestamp(event), event));
  }

  /// Prints an informational event. Mirrors `StdOutLogger.info`.
  fn info(&self, event: &dyn LogEvent) {
    self.println(&line("INFO", &self.timestamp(event), event));
  }

  /// Prints a debug event. Mirrors `StdOutLogger.debug`.
  fn debug(&self, event: &dyn LogEvent) {
    self.println(&line("DEBUG", &self.timestamp(event), event));
  }
}

/// Returns the line of `event` without the cause: the `ErrorFormat`,
/// `WarningFormat`, `InfoFormat` and `DebugFormat` of `StdOutLogger`, and
/// their `WithMarker` forms.
///
/// Pekko formats `event.message` with `%s` (Logging.scala:1020-1095), which
/// writes a `null` message as `null`, so an event without a message is
/// written the same way.
fn line(level: &str, timestamp: &str, event: &dyn LogEvent) -> String {
  let mut line = format!("[{level}] ");
  if let Some(marker) = event.marker_name() {
    line.push('[');
    line.push_str(marker);
    line.push(']');
  }
  line.push_str(&format!(
    "[{timestamp}] [{}] [{}]{} {}",
    thread_label(event),
    event.log_source(),
    format_mdc(event.mdc()),
    event.message().unwrap_or("null"),
  ));
  line
}

/// Returns the name of the thread that made `event`, or the tag of its
/// execution context where the host cannot name the thread. The text is empty
/// when the host could tell neither.
fn thread_label(event: &dyn LogEvent) -> Cow<'_, str> {
  match event.thread_name() {
    | Some(name) => Cow::Borrowed(name),
    | None => Cow::Owned(event.context_id().map_or_else(String::new, context_tag)),
  }
}

/// Returns the cause part of an error line.
///
/// Mirrors `Logging.stackTraceFor` (`Logging.scala:1165-1174`). An event
/// without a cause, or with `Error.NoCause`, adds nothing. A cause with a stack
/// trace is written on the lines below, `<cause class>: <cause message>` and then
/// the frames, as `printStackTrace` writes it, and each failure below it follows
/// on a line `Caused by: <class>: <message>`. A nested failure has no frames,
/// since it carries no stack of its own. A cause without one is written as Pekko
/// writes a `NoStackTrace`, ` (<cause class>: <cause message>)`. A cause whose
/// message the event does not carry is written as its name alone, since the
/// port's name of such a cause is its `Debug` text, which already holds what it
/// says.
fn stack_trace_for(event: &dyn LogEvent) -> String {
  let name = match event.logged_cause() {
    | LoggedCause::Absent | LoggedCause::NoCause => return String::new(),
    | LoggedCause::Real => event.cause_name().unwrap_or("Throwable"),
  };
  let cause = match event.cause_message() {
    | Some(message) => format!("{name}: {message}"),
    | None => String::from(name),
  };
  match event.cause_stack_trace() {
    | Some(trace) => {
      let mut text = format!("\n{cause}\n{trace}");
      for nested in iter::successors(event.nested_cause(), |nested| nested.cause()) {
        if !text.ends_with('\n') {
          text.push('\n');
        }
        text.push_str(&format!("Caused by: {}", describe(nested)));
      }
      text
    },
    | None => format!(" ({cause})"),
  }
}

/// Returns `cause` as `Throwable.toString` writes it, `<class>: <message>`, or
/// the class alone where the message is `null`.
///
/// A wrapper of the kernel records no type name, so its kind gives the class.
/// A value whose type is not known is written as its message, and one without
/// either by its [`FailureCause::logged_name`].
fn describe(cause: &FailureCause) -> String {
  match (cause.class_name(), cause.message()) {
    | (Some(class), Some(message)) => format!("{class}: {message}"),
    | (Some(class), None) => String::from(class),
    | (None, _) => String::from(cause.logged_name()),
  }
}

/// Returns the diagnostic context as `[key:value]` for each entry.
///
/// Mirrors `StdOutLogger.formatMDC`. A `String` or a `&'static str` is written as
/// its text, as Scala's string interpolation writes it; another value as its
/// `Debug`.
fn format_mdc(mdc: &Mdc) -> String {
  let mut text = String::new();
  for (key, value) in mdc {
    let string = value.downcast_ref::<String>().map(String::as_str);
    match string.or_else(|| value.downcast_ref::<&'static str>().copied()) {
      | Some(value) => text.push_str(&format!("[{key}:{value}]")),
      | None => text.push_str(&format!("[{key}:{value:?}]")),
    }
  }
  text
}
