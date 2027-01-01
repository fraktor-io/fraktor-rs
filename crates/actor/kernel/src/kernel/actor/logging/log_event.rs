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

//! The facts every log event carries.

use fraktor_actor_domain::event::{LogEventKind, LoggedCause, ThrowableDecision};

use crate::kernel::actor::logging::log_level::LogLevel;
use crate::kernel::actor::logging::ActorLogClass;
use crate::kernel::actor::logging::LogMarker;
use crate::kernel::actor::logging::Mdc;
use crate::kernel::actor::logging::MdcValue;
use crate::kernel::actor::supervision::FailureCause;
use core::any::TypeId;
use core::fmt::Display;
use core::time::Duration;

#[cfg(test)]
#[path = "log_event_test.rs"]
mod tests;

/// The facts that every log event carries.
///
/// Mirrors `org.apache.pekko.event.Logging.LogEvent`. Like Pekko's, an event
/// records the wall-clock time and the thread of its creation, which the
/// execution host gives. On a host without a wall clock it records the
/// [`uptime`](Self::uptime) instead, and on one without thread names the
/// [`context_id`](Self::context_id). The kind of a cause is reported as its
/// name, which is what
/// `org.apache.pekko.event.Logging.LogEventWithCause` lets a filter compare.
pub trait LogEvent {
  /// Returns the severity of this event.
  fn level(&self) -> LogLevel;

  /// Returns the source of this event.
  fn log_source(&self) -> &str;

  /// Returns the numeric class of the source of this event.
  fn log_class(&self) -> i32;

  /// Returns the concrete type of the source actor when known. The default is `None`.
  fn actor_log_class(&self) -> Option<ActorLogClass> {
    None
  }

  /// Returns the explicit logger name set on this event, if any.
  ///
  /// Mirrors the custom logger name set via `ActorContext.setLoggerName` on a
  /// typed actor. When `None`, consumers fall back to [`LogEvent::actor_log_class`]
  /// or [`LogEvent::log_source`].
  fn logger_name(&self) -> Option<&str> {
    None
  }

  /// Returns the message of this event, or `None` when the event has none.
  ///
  /// Mirrors `LogEvent.message`, which "may be any object or null"
  /// (Logging.scala:765). The failure log passes `cause.getMessage`, so a
  /// failure without a message is logged with `None`.
  fn message(&self) -> Option<&str>;

  /// Returns the extra values added to the diagnostic context.
  fn mdc(&self) -> &Mdc;

  /// Returns whether this event has a cause, and whether that cause is
  /// `Error.NoCause`.
  ///
  /// Pekko compares the cause with `null` and with the object `Error.NoCause`
  /// (`event/slf4j/Slf4jLogger.scala:96-99`, `event/Logging.scala:1166`). The
  /// event answers from what it was made with, never from the name of the
  /// cause. The default is [`LoggedCause::Real`] for an event with a
  /// [`cause_name`](Self::cause_name), whatever that name is, and
  /// [`LoggedCause::Absent`] for one without. An event kind of its own that
  /// stands for `Error.NoCause` overrides it. An event that answers
  /// [`LoggedCause::Real`] has a [`cause_name`](Self::cause_name).
  fn logged_cause(&self) -> LoggedCause {
    match self.cause_name() {
      | None => LoggedCause::Absent,
      | Some(_) => LoggedCause::Real,
    }
  }

  /// Returns the name of the cause, or `None` when the event has no cause.
  /// [`logged_cause`](Self::logged_cause) tells what kind of cause it is.
  fn cause_name(&self) -> Option<&str>;

  /// Returns the message of the cause, or `None` when the event carries
  /// none.
  ///
  /// Mirrors `LogEventWithCause.cause.getMessage`, which Pekko's
  /// `ErrorFilter` matches a filter's text against as well as the
  /// event's own message. The default is `None`, so an event kind that
  /// carries no cause message answers as it did before.
  fn cause_message(&self) -> Option<&str> {
    None
  }

  /// Returns the stack trace recorded with the cause, or `None` when the event
  /// has no cause, the cause is a `NoStackTrace` in Pekko, or the host cannot
  /// walk its stack.
  ///
  /// Mirrors what `LogEventWithCause.cause.printStackTrace` writes after the
  /// first line. The stack is the one that made the event, since a Rust cause
  /// records none of its own. The default is `None`.
  fn cause_stack_trace(&self) -> Option<&(dyn Display + Send + Sync)> {
    None
  }

  /// Returns whether the cause is a `NoStackTrace`, which a logger writes as its
  /// class and its message alone.
  ///
  /// Mirrors the type test `case _: NoStackTrace` of `Logging.stackTraceFor`
  /// (`event/Logging.scala:1167`). It answers from the cause itself, so it holds
  /// also on a host that cannot walk its stack, where
  /// [`cause_stack_trace`](Self::cause_stack_trace) is `None` for every cause. An
  /// event without a cause, or with `Error.NoCause`, answers `false`; that is the
  /// business of [`logged_cause`](Self::logged_cause). The default is `false`.
  fn cause_is_no_stack_trace(&self) -> bool {
    false
  }

  /// Returns the failure that the cause was raised around, or `None` when the
  /// cause has none or the event has no cause.
  ///
  /// Mirrors `LogEventWithCause.cause.getCause`. The failures further down are
  /// read through [`FailureCause::cause`]. The default is `None`.
  fn nested_cause(&self) -> Option<&FailureCause> {
    None
  }

  /// Returns the milliseconds since the Unix epoch this event was made at,
  /// or `None` when the host has no wall clock.
  ///
  /// Mirrors `LogEvent.timestamp`. The default is `None`.
  fn timestamp(&self) -> Option<i64> {
    None
  }

  /// Returns the time of the host's monotonic clock this event was made at,
  /// which an event without a [`timestamp`](Self::timestamp) records in its
  /// place, or `None` when the host has no such clock.
  ///
  /// It is no time since the Unix epoch, and Pekko has no counterpart, since
  /// the JVM always has a wall clock. The default is `None`.
  fn uptime(&self) -> Option<Duration> {
    None
  }

  /// Returns the name of the thread this event was made on, or `None` when
  /// the host cannot name it.
  ///
  /// Mirrors `LogEvent.thread.getName`. The default is `None`.
  fn thread_name(&self) -> Option<&str> {
    None
  }

  /// Returns the id of the execution context this event was made in, which an
  /// event without a [`thread_name`](Self::thread_name) records in its place,
  /// or `None` when the host cannot tell contexts apart.
  ///
  /// Pekko has no counterpart, since every thread of the JVM has a name. The
  /// default is `None`.
  fn context_id(&self) -> Option<usize> {
    None
  }

  /// Returns the marker this event carries, if any.
  ///
  /// Mirrors `LogEventWithMarker.marker`. The default is `None`, so an
  /// unmarked event kind or external implementor answers as it did before.
  fn marker(&self) -> Option<&LogMarker> {
    None
  }

  /// Returns the name of the marker this event carries, if any.
  ///
  /// Mirrors `LogEventWithMarker.marker.name`.
  fn marker_name(&self) -> Option<&str> {
    self.marker().map(LogMarker::name)
  }

  /// Returns the value of the marker property named `key`, if any.
  ///
  /// Mirrors `LogEventWithMarker.marker.properties.get(key)`.
  fn marker_property(&self, key: &str) -> Option<&MdcValue> {
    self.marker().and_then(|marker| marker.properties().get(key))
  }

  /// Returns the `TypeId` of the concrete cause value, when the event carries
  /// one.
  ///
  /// Pekko's `LogEventWithCause.cause` is a `Throwable`, so a filter compares
  /// the runtime class of the cause (`ClassTag.runtimeClass`). The port keeps
  /// the cause value itself, and this answers with its exact type. The default
  /// is `None`, so an event kind that carries no cause value answers as it did
  /// before.
  fn cause_type_id(&self) -> Option<TypeId> {
    None
  }

  /// Returns whether a logger hands the cause of this event on as a `Throwable`.
  ///
  /// Mirrors which events `Slf4jLogger.receive` logs with one
  /// (`event/slf4j/Slf4jLogger.scala:94-128`): an error with a cause other than
  /// `Error.NoCause`, and a warning with any cause.
  /// [`ThrowableDecision::has_throwable`] decides it.
  fn has_throwable(&self) -> bool {
    let kind = match self.level() {
      | LogLevel::Off => return false,
      | LogLevel::Error => LogEventKind::Error,
      | LogLevel::Warning => LogEventKind::Warning,
      | LogLevel::Info => LogEventKind::Info,
      | LogLevel::Debug => LogEventKind::Debug,
    };
    ThrowableDecision::has_throwable(kind, self.logged_cause())
  }
}
