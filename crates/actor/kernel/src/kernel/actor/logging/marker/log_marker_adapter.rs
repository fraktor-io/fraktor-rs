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

//! The adapter that publishes a marked log event.

use alloc::format;
use alloc::string::String;
use alloc::string::ToString;
use core::fmt;

use crate::kernel::actor::logging::filter::DefaultLoggingFilter;
use crate::kernel::actor::logging::filter::LoggingFilter;
use crate::kernel::actor::logging::log_publisher::format_template;
use crate::kernel::actor::logging::{Debug, Error, Info, LogClass, LogLevel, LogMarker, Warning};
use crate::kernel::actor::supervision::NoStackTrace;
use crate::kernel::event::EventStream;
use crate::kernel::sync::Arc;

/// Publishes marked log events on an event stream.
///
/// Mirrors `org.apache.pekko.event.MarkerLoggingAdapter`: it is built from an
/// event stream, a log source and a log class, and its `info` and `error`
/// publish the corresponding events on that stream. Like the adapter
/// `Logging.withMarker(bus, logSource)` makes, it first asks a
/// `DefaultLoggingFilter` over the stream's level, with the marker.
#[derive(Clone)]
pub struct LogMarkerAdapter {
  event_stream: EventStream,
  log_source: String,
  log_class: LogClass,
  filter: DefaultLoggingFilter,
}

impl LogMarkerAdapter {
  /// Creates an adapter that publishes on `event_stream`.
  pub fn new(event_stream: EventStream, log_source: &str, log_class: LogClass) -> Self {
    let filter = DefaultLoggingFilter::new(&event_stream);
    Self { event_stream, log_source: log_source.to_string(), log_class, filter }
  }

  /// Publishes an informational event that carries `marker`.
  pub fn info(&self, marker: LogMarker, message: &str) {
    if !self.filter.is_info_enabled_with_marker(None, &self.log_source, &marker) {
      return;
    }
    let event = Info::new(self.log_source.clone(), self.log_class.value(), message).with_marker(marker);
    self.event_stream.publish(event);
  }

  /// Publishes an informational event that carries `marker` and whose message
  /// formats `template` with `args`.
  ///
  /// Mirrors `MarkerLoggingAdapter.info(marker, template, arg1)` when `arg1` is
  /// an array: Pekko spreads the array so that each element fills its own `{}`
  /// placeholder. The port takes the elements as one slice and formats them as
  /// [`LogPublisher::log`](crate::kernel::actor::logging::LogPublisher::log)
  /// does: left to right, one element per placeholder, an unmatched `{}` left as
  /// written, and ` WARNING arguments left: <n>` for elements beyond the
  /// placeholders.
  pub fn info_with_args<A: fmt::Display>(&self, marker: LogMarker, template: &str, args: &[A]) {
    if !self.filter.is_info_enabled_with_marker(None, &self.log_source, &marker) {
      return;
    }
    self.info(marker, &format_template(template, args));
  }

  /// Publishes an error event that carries `marker`, `message`, and the cause.
  ///
  /// The cause is kept as two separate values. Its cause name is the whole
  /// `Debug` rendering of `cause`, and the error event keeps it as
  /// `Error::cause_name`, which a filter compares with `EventFilter::typed`.
  /// For an ordinary cause name, `EventFilter::typed(name)` compares `name`
  /// with the entire `Debug` string by exact match, not with a type name
  /// extracted from it. The default `EventFilter::error()` instead accepts any
  /// cause. A cause whose `Debug` is derived and includes fields may vary its
  /// rendered string with field values, so an ordinary typed filter must pass the
  /// string the event actually carries. The cause message is a different value:
  /// the cause's `Display` text, which stands in for Pekko's `cause.getMessage`.
  /// The two are read independently and are not interchangeable.
  pub fn error<C>(&self, marker: LogMarker, cause: C, message: &str)
  where
    C: fmt::Debug + fmt::Display,
  {
    if !self.filter.is_error_enabled_with_marker(None, &self.log_source, &marker) {
      return;
    }
    let event = Error::with_cause_and_message(
      format!("{:?}", cause),
      Some(format!("{}", cause)),
      self.log_source.clone(),
      self.log_class.value(),
      Some(message),
    )
    .with_marker(marker);
    self.event_stream.publish(event);
  }

  /// Publishes an unmarked event at `level` whose message formats `template` with `args`.
  ///
  /// Mirrors `LoggingAdapter.log(level, template, args)` inherited by `MarkerLoggingAdapter`.
  pub fn log<A: fmt::Display>(&self, level: LogLevel, template: &str, args: &[A]) {
    if !self.is_enabled(level) {
      return;
    }
    let message = format_template(template, args);
    let log_class = self.log_class.value();
    match level {
      | LogLevel::Off => {},
      | LogLevel::Error => self.event_stream.publish(Error::new(self.log_source.clone(), log_class, &message)),
      | LogLevel::Warning => self.event_stream.publish(Warning::new(self.log_source.clone(), log_class, &message)),
      | LogLevel::Info => self.event_stream.publish(Info::new(self.log_source.clone(), log_class, &message)),
      | LogLevel::Debug => self.event_stream.publish(Debug::new(self.log_source.clone(), log_class, &message)),
    }
  }

  /// Publishes a marked event at `level` whose message formats `template` with `args`.
  ///
  /// Mirrors `MarkerLoggingAdapter.log(marker, level, template, args)`.
  pub fn log_with_marker<A: fmt::Display>(&self, marker: LogMarker, level: LogLevel, template: &str, args: &[A]) {
    if !self.is_enabled_with_marker(level, &marker) {
      return;
    }
    let message = format_template(template, args);
    let log_class = self.log_class.value();
    match level {
      | LogLevel::Off => {},
      | LogLevel::Error => {
        self.event_stream.publish(Error::new(self.log_source.clone(), log_class, &message).with_marker(marker))
      },
      | LogLevel::Warning => {
        self.event_stream.publish(Warning::new(self.log_source.clone(), log_class, &message).with_marker(marker))
      },
      | LogLevel::Info => {
        self.event_stream.publish(Info::new(self.log_source.clone(), log_class, &message).with_marker(marker))
      },
      | LogLevel::Debug => {
        self.event_stream.publish(Debug::new(self.log_source.clone(), log_class, &message).with_marker(marker))
      },
    }
  }

  /// Publishes an unmarked error event carrying `cause` and formatting `template` with `args`.
  ///
  /// Mirrors `LoggingAdapter.error(cause, template, args)` inherited by `MarkerLoggingAdapter`.
  pub fn error_with_cause<C, A>(&self, cause: Arc<C>, template: &str, args: &[A])
  where
    C: fmt::Debug + fmt::Display + Send + Sync + 'static,
    A: fmt::Display,
  {
    if !self.filter.is_error_enabled(None, &self.log_source) {
      return;
    }
    self.event_stream.publish(self.error_event(cause, template, args));
  }

  /// Publishes what [`error_with_cause`](Self::error_with_cause) does for a `cause` that is
  /// logged without a stack trace (`Logging.scala:1167`).
  pub fn error_no_stack_trace<C, A>(&self, cause: Arc<C>, template: &str, args: &[A])
  where
    C: NoStackTrace + fmt::Debug + fmt::Display + Send + Sync + 'static,
    A: fmt::Display,
  {
    if self.filter.is_error_enabled(None, &self.log_source) {
      self.event_stream.publish(self.error_event(cause, template, args).without_stack_trace());
    }
  }

  fn error_event<C, A>(&self, cause: Arc<C>, template: &str, args: &[A]) -> Error
  where
    C: fmt::Debug + fmt::Display + Send + Sync + 'static,
    A: fmt::Display,
  {
    let message = format_template(template, args);
    Error::with_shared_cause(cause, self.log_source.clone(), self.log_class.value(), &message)
  }

  fn is_enabled(&self, level: LogLevel) -> bool {
    match level {
      | LogLevel::Off => false,
      | LogLevel::Error => self.filter.is_error_enabled(None, &self.log_source),
      | LogLevel::Warning => self.filter.is_warning_enabled(None, &self.log_source),
      | LogLevel::Info => self.filter.is_info_enabled(None, &self.log_source),
      | LogLevel::Debug => self.filter.is_debug_enabled(None, &self.log_source),
    }
  }

  fn is_enabled_with_marker(&self, level: LogLevel, marker: &LogMarker) -> bool {
    match level {
      | LogLevel::Off => false,
      | LogLevel::Error => self.filter.is_error_enabled_with_marker(None, &self.log_source, marker),
      | LogLevel::Warning => self.filter.is_warning_enabled_with_marker(None, &self.log_source, marker),
      | LogLevel::Info => self.filter.is_info_enabled_with_marker(None, &self.log_source, marker),
      | LogLevel::Debug => self.filter.is_debug_enabled_with_marker(None, &self.log_source, marker),
    }
  }
}
