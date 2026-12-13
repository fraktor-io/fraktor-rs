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

use crate::kernel::actor::logging::default_logging_filter::DefaultLoggingFilter;
use crate::kernel::actor::logging::log_publisher::format_template;
use crate::kernel::actor::logging::logging_filter::LoggingFilter;
use crate::kernel::actor::logging::{Error, Info, LogClass, LogMarker};
use crate::kernel::event::EventStream;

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
  /// extracted from it. The default `EventFilter::error()` and
  /// `EventFilter::typed(Error::NO_CAUSE_NAME)` instead accept any cause.
  /// A cause whose `Debug` is derived and includes fields may vary its rendered
  /// string with field values, so an ordinary typed filter must pass the string
  /// the event actually carries.
  /// The cause message is a different value: the cause's `Display` text, which
  /// stands in for Pekko's `cause.getMessage`. The two are read independently
  /// and are not interchangeable.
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
}
