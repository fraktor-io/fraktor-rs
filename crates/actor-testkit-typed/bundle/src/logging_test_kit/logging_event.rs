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

//! One log event as the logging test kit sees it.

use std::{
  any::{type_name, Any, TypeId},
  collections::BTreeMap,
};

use fraktor_actor_domain::event::{LogEventKind, LoggedCause, ThrowableDecision};
use fraktor_actor_kernel::kernel::{
  actor::logging::{Debug, Error, Info, LogEvent, LogLevel as ClassicLogLevel, MdcValue, Warning},
  message::Message,
};
use fraktor_actor_typed_kernel::logging::{LogLevel, TraceLogEvent};

#[cfg(test)]
#[path = "logging_event_test.rs"]
mod tests;

/// The key of the diagnostic context that names the source of an event.
///
/// Mirrors the `pekkoSource` entry that Pekko's `Slf4jLogger` puts in the
/// MDC of every event it logs.
const SOURCE_KEY: &str = "pekkoSource";

/// One log event, as a [`LoggingTestKit`](super::LoggingTestKit) matches it.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.LoggingEvent`. The thread
/// name and the wall-clock time are `None` when the host cannot tell them,
/// as the kernel's `LogEvent` answers. The cause is kept as the name and the type of the value the
/// failure carried, which is what a filter compares where Pekko compares the class
/// of the `Throwable`, and as its message, the `getMessage` of the `Throwable`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoggingEvent {
  level: LogLevel,
  message: Option<String>,
  logger_name: String,
  thread_name: Option<String>,
  time_stamp: Option<i64>,
  marker: Option<String>,
  cause_name: Option<String>,
  cause_message: Option<String>,
  cause_type_id: Option<TypeId>,
  mdc: BTreeMap<String, String>,
}

impl LoggingEvent {
  /// Creates an event of `level` that `logger_name` logged with `message`,
  /// without a marker, a cause, or a diagnostic context.
  ///
  /// Mirrors `LoggingEvent(level, loggerName, threadName, message,
  /// timeStamp)`.
  pub fn new(level: LogLevel, logger_name: impl Into<String>, message: impl Into<String>) -> Self {
    Self {
      level,
      message: Some(message.into()),
      logger_name: logger_name.into(),
      thread_name: None,
      time_stamp: None,
      marker: None,
      cause_name: None,
      cause_message: None,
      cause_type_id: None,
      mdc: BTreeMap::new(),
    }
  }

  /// Returns this event with a cause of the concrete type `C`.
  ///
  /// Mirrors the `throwable` of a `LoggingEvent`: the cause is named after
  /// the type, as the kernel names the value a failure carries. It has no
  /// message, since only its type is given.
  #[must_use]
  pub fn with_cause<C: Any>(mut self) -> Self {
    self.cause_name = Some(type_name::<C>().to_owned());
    self.cause_message = None;
    self.cause_type_id = Some(TypeId::of::<C>());
    self
  }

  /// Returns this event with a cause that is known only by its name, as the
  /// kernel names the exceptions Pekko throws (`ActorInitializationException`
  /// and the like).
  #[must_use]
  pub fn with_cause_named(mut self, cause_name: impl Into<String>) -> Self {
    self.cause_name = Some(cause_name.into());
    self.cause_message = None;
    self.cause_type_id = None;
    self
  }

  /// Returns this event without a message.
  ///
  /// Mirrors a `LoggingEvent` whose `message` is `null`, which Logback's
  /// `getFormattedMessage` gives for an event logged with a `null` message
  /// (TestAppender.scala:104).
  #[must_use]
  pub fn without_message(mut self) -> Self {
    self.message = None;
    self
  }

  /// Returns this event logged on the thread named `thread_name`.
  #[must_use]
  pub fn with_thread_name(mut self, thread_name: impl Into<String>) -> Self {
    self.thread_name = Some(thread_name.into());
    self
  }

  /// Returns this event logged at `time_stamp`, the milliseconds since the
  /// Unix epoch.
  #[must_use]
  pub const fn with_time_stamp(mut self, time_stamp: i64) -> Self {
    self.time_stamp = Some(time_stamp);
    self
  }

  /// Returns this event with the name of a marker.
  #[must_use]
  pub fn with_marker(mut self, marker: impl Into<String>) -> Self {
    self.marker = Some(marker.into());
    self
  }

  /// Returns this event with the diagnostic context `mdc`.
  #[must_use]
  pub fn with_mdc(mut self, mdc: BTreeMap<String, String>) -> Self {
    self.mdc = mdc;
    self
  }

  /// Converts a log event the kernel publishes.
  ///
  /// Mirrors what Pekko's `Slf4jLogger` hands to Logback for an event of the
  /// event stream: the logger is named after the class of the source, or
  /// after the source itself when the event has no class (Pekko's
  /// `DummyClassForStringSources`); the MDC carries the source under
  /// `pekkoSource`, then the event's own entries. The converted event has a
  /// cause when `Slf4jLogger` logs `event` with a `Throwable`, which
  /// [`ThrowableDecision::has_throwable`] decides.
  ///
  /// # Panics
  ///
  /// Panics when the level of `event` is not one of the error, warning, info,
  /// and debug levels.
  pub fn from_log_event(event: &dyn LogEvent) -> Self {
    let logger_name = match event.logger_name() {
      | Some(name) => name.to_owned(),
      | None => match event.actor_log_class() {
        | Some(class) => class.type_name().to_owned(),
        | None => event.log_source().to_owned(),
      },
    };
    let mut mdc = BTreeMap::new();
    mdc.insert(SOURCE_KEY.to_owned(), event.log_source().to_owned());
    for (key, value) in event.mdc() {
      mdc.insert(key.clone(), Self::mdc_text(value));
    }
    let (level, kind) = match event.level() {
      | ClassicLogLevel::Error => (LogLevel::Error, LogEventKind::Error),
      | ClassicLogLevel::Warning => (LogLevel::Warn, LogEventKind::Warning),
      | ClassicLogLevel::Info => (LogLevel::Info, LogEventKind::Info),
      | ClassicLogLevel::Debug => (LogLevel::Debug, LogEventKind::Debug),
      | unsupported @ ClassicLogLevel::Off => panic!("Unsupported log level [{unsupported:?}]"),
    };
    let has_throwable = ThrowableDecision::has_throwable(kind, Self::logged_cause(event.cause_name()));
    let cause_name = event.cause_name().filter(|_| has_throwable);
    let cause_message = cause_name.and(event.cause_message());
    Self {
      level,
      message: Self::slf4j_message(event, level, cause_message).map(str::to_owned),
      logger_name,
      thread_name: event.thread_name().map(str::to_owned),
      time_stamp: event.timestamp(),
      marker: event.marker_name().map(str::to_owned),
      cause_name: cause_name.map(str::to_owned),
      cause_message: cause_message.map(str::to_owned),
      cause_type_id: event.cause_type_id().filter(|_| has_throwable),
      mdc,
    }
  }

  /// Tells the cause named `cause_name` apart from `Error.NoCause` and from no cause.
  fn logged_cause(cause_name: Option<&str>) -> LoggedCause {
    match cause_name {
      | None => LoggedCause::Absent,
      | Some(Error::NO_CAUSE_NAME) => LoggedCause::NoCause,
      | Some(_) => LoggedCause::Real,
    }
  }

  /// Returns the formatted message Logback gives for what `Slf4jLogger`
  /// logs of `event`.
  ///
  /// Mirrors `Slf4jLogger.receive` (Slf4jLogger.scala:94-127) and
  /// `getFormattedMessage` (TestAppender.scala:104). An error or a warning is
  /// logged with its message, or with `cause_message`, the message of the
  /// `Throwable` it is logged with, when it has none. A message still missing
  /// stays `None`. An info or a debug event is logged as `"{}"` with the
  /// message as the argument, which SLF4J formats as `null` when the message
  /// is missing.
  fn slf4j_message<'a>(event: &'a dyn LogEvent, level: LogLevel, cause_message: Option<&'a str>) -> Option<&'a str> {
    match level {
      | LogLevel::Error | LogLevel::Warn => event.message().or(cause_message),
      | _ => Some(event.message().unwrap_or("null")),
    }
  }

  /// Converts a typed `TRACE` log event published to the system event stream.
  pub fn from_trace_log_event(event: &TraceLogEvent) -> Self {
    let logger_name = match event.logger_name() {
      | Some(name) => name.to_owned(),
      | None => match event.actor_log_class() {
        | Some(class) => class.type_name().to_owned(),
        | None => event.log_source().to_owned(),
      },
    };
    let mut mdc = BTreeMap::new();
    mdc.insert(SOURCE_KEY.to_owned(), event.log_source().to_owned());
    for (key, value) in event.mdc() {
      mdc.insert(key.clone(), Self::mdc_text(value));
    }
    Self {
      level: LogLevel::Trace,
      message: Some(event.message().to_owned()),
      logger_name,
      thread_name: event.thread_name().map(str::to_owned),
      time_stamp: event.timestamp(),
      marker: event.marker_name().map(str::to_owned),
      cause_name: event.cause_name().map(str::to_owned),
      cause_message: event.cause_message().map(str::to_owned),
      cause_type_id: event.cause_type_id(),
      mdc,
    }
  }

  /// Converts `message` when it carries one of the kernel's or typed layer's log events.
  pub(crate) fn from_message(message: &Message) -> Option<Self> {
    if let Some(event) = message.downcast_ref::<Error>() {
      return Some(Self::from_log_event(event));
    }
    if let Some(event) = message.downcast_ref::<Warning>() {
      return Some(Self::from_log_event(event));
    }
    if let Some(event) = message.downcast_ref::<Info>() {
      return Some(Self::from_log_event(event));
    }
    if let Some(event) = message.downcast_ref::<Debug>() {
      return Some(Self::from_log_event(event));
    }
    message.downcast_ref::<TraceLogEvent>().map(Self::from_trace_log_event)
  }

  /// Renders a value of the diagnostic context as Pekko's `String.valueOf`
  /// does: a string is its text, and any other value its `Debug` form.
  fn mdc_text(value: &MdcValue) -> String {
    if let Some(text) = value.downcast_ref::<String>() {
      return text.clone();
    }
    if let Some(text) = value.downcast_ref::<&str>() {
      return (*text).to_owned();
    }
    format!("{value:?}")
  }

  /// Returns the level of the event.
  pub const fn level(&self) -> LogLevel {
    self.level
  }

  /// Returns the message of the event, or `None` when it has none.
  ///
  /// Mirrors `LoggingEvent.message`, which is `null` for an event logged
  /// without one.
  pub fn message(&self) -> Option<&str> {
    self.message.as_deref()
  }

  /// Returns the name of the logger that logged the event.
  pub fn logger_name(&self) -> &str {
    &self.logger_name
  }

  /// Returns the name of the thread the event was logged on, when the host
  /// can tell it.
  pub fn thread_name(&self) -> Option<&str> {
    self.thread_name.as_deref()
  }

  /// Returns the milliseconds since the Unix epoch the event was logged at,
  /// when the host has a wall clock.
  pub const fn time_stamp(&self) -> Option<i64> {
    self.time_stamp
  }

  /// Returns the name of the marker of the event, if it has one.
  pub fn marker(&self) -> Option<&str> {
    self.marker.as_deref()
  }

  /// Returns the name of the cause, or `None` when the event has no cause.
  pub fn cause_name(&self) -> Option<&str> {
    self.cause_name.as_deref()
  }

  /// Returns the message of the cause, or `None` when the event has no cause
  /// or its cause has no message.
  ///
  /// Mirrors `getMessage` of `LoggingEvent.throwable`.
  pub fn cause_message(&self) -> Option<&str> {
    self.cause_message.as_deref()
  }

  /// Returns the concrete type of the cause, when the event carries one
  /// whose type is known.
  pub const fn cause_type_id(&self) -> Option<TypeId> {
    self.cause_type_id
  }

  /// Returns the diagnostic context of the event.
  pub const fn mdc(&self) -> &BTreeMap<String, String> {
    &self.mdc
  }

  /// Returns the source of the event: its `pekkoSource` entry, or the empty
  /// text when it has none.
  ///
  /// Mirrors `LoggingTestKitImpl.sourceOrEmpty`.
  pub fn source(&self) -> &str {
    self.mdc.get(SOURCE_KEY).map_or("", String::as_str)
  }
}
