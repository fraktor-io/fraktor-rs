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

use fraktor_actor_kernel::kernel::{
  actor::logging::{
    downcast_log_event,
    slf4j::{Slf4jMdc, Slf4jRecord},
    LogEvent, Mdc,
  },
  message::Message,
};
use fraktor_actor_typed_kernel::logging::{LogLevel, TraceLogEvent};

#[cfg(test)]
#[path = "logging_event_test.rs"]
mod tests;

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
  cause_is_no_stack_trace: bool,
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
      cause_is_no_stack_trace: false,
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
    self.cause_is_no_stack_trace = false;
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
    self.cause_is_no_stack_trace = false;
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
  /// `DummyClassForStringSources`). The MDC is the one of a typed actor: the source
  /// under `pekkoSource`, then the event's own entries, among which a typed logger
  /// puts the others of `ActorMdc.setMdc` (ActorMdc.scala:33-45). The converted event has a
  /// cause when `Slf4jLogger` logs `event` with a `Throwable`, which
  /// [`LogEvent::has_throwable`] tells.
  ///
  /// # Panics
  ///
  /// Panics when the level of `event` is not one of the error, warning, info,
  /// and debug levels.
  pub fn from_log_event(event: &dyn LogEvent) -> Self {
    let record = Slf4jRecord::new(event);
    let level =
      LogLevel::from_classic(event.level()).unwrap_or_else(|| panic!("Unsupported log level [{:?}]", event.level()));
    let has_throwable = event.has_throwable();
    Self {
      level,
      message: record.message().map(str::to_owned),
      logger_name: record.logger_name().to_owned(),
      thread_name: event.thread_name().map(str::to_owned),
      time_stamp: event.timestamp(),
      marker: event.marker_name().map(str::to_owned),
      cause_name: record.cause_name().map(str::to_owned),
      cause_message: record.cause_message().map(str::to_owned),
      cause_type_id: event.cause_type_id().filter(|_| has_throwable),
      cause_is_no_stack_trace: has_throwable && event.cause_is_no_stack_trace(),
      mdc: Self::typed_mdc(event.log_source(), event.mdc()),
    }
  }

  /// Converts a typed `TRACE` log event published to the system event stream.
  pub fn from_trace_log_event(event: &TraceLogEvent) -> Self {
    let logger_name = Slf4jRecord::name_of(event.logger_name(), event.actor_log_class(), event.log_source());
    Self {
      level: LogLevel::Trace,
      message: Some(event.message().to_owned()),
      logger_name: logger_name.to_owned(),
      thread_name: event.thread_name().map(str::to_owned),
      time_stamp: event.timestamp(),
      marker: event.marker_name().map(str::to_owned),
      cause_name: event.cause_name().map(str::to_owned),
      cause_message: event.cause_message().map(str::to_owned),
      cause_type_id: event.cause_type_id(),
      cause_is_no_stack_trace: event.cause_is_no_stack_trace(),
      mdc: Self::typed_mdc(event.log_source(), event.mdc()),
    }
  }

  /// Returns the MDC of an event of `log_source` with the entries of `context`.
  ///
  /// The properties of a marker and the time of an event are entries of the classic
  /// `Slf4jLogger` alone (Slf4jLogger.scala:135-153), so they are not among these.
  fn typed_mdc(log_source: &str, context: &Mdc) -> BTreeMap<String, String> {
    Slf4jMdc { marker: None, log_source, thread_name: None, timestamp: None, system: None, context }.entries()
  }

  /// Converts `message` when it carries one of the kernel's or typed layer's log events.
  pub(crate) fn from_message(message: &Message) -> Option<Self> {
    if let Some(event) = downcast_log_event(message) {
      return Some(Self::from_log_event(event));
    }
    message.downcast_ref::<TraceLogEvent>().map(Self::from_trace_log_event)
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

  /// Returns whether the event was logged with a cause that is a `NoStackTrace`.
  ///
  /// The event of the kernel answers, as it does for the loggers. An event that is
  /// made by hand does not know it of a cause given by its type or name.
  pub(crate) const fn cause_is_no_stack_trace(&self) -> bool {
    self.cause_is_no_stack_trace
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
    Slf4jMdc::source_of(&self.mdc).unwrap_or_default()
  }
}
