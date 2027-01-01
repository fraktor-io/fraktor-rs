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

//! The warning event.

use alloc::format;
use alloc::string::String;
use alloc::string::ToString;
use core::any::TypeId;
use core::fmt;
use core::time::Duration;

use fraktor_actor_domain::event::LoggedCause;

use crate::kernel::actor::logging::empty_mdc;
use crate::kernel::actor::logging::event_origin::EventOrigin;
use crate::kernel::actor::logging::log_event::LogEvent;
use crate::kernel::actor::logging::log_level::LogLevel;
use crate::kernel::actor::logging::ActorLogClass;
use crate::kernel::actor::logging::LogMarker;
use crate::kernel::actor::logging::Mdc;
use crate::kernel::actor::supervision::FailureCause;

/// A warning event.
///
/// Mirrors `org.apache.pekko.event.Logging.Warning` together with `Warning4`,
/// the subclass that carries a cause. Pekko keeps the cause as a `Throwable`;
/// the port keeps its name and its type, as [`Error`](super::Error) does.
#[derive(Clone)]
pub struct Warning {
  origin: EventOrigin,
  cause_kind: LoggedCause,
  cause: Option<String>,
  cause_message: Option<String>,
  cause_type_id: Option<TypeId>,
  cause_is_no_stack_trace: bool,
  log_source: String,
  log_class: i32,
  actor_log_class: Option<ActorLogClass>,
  logger_name: Option<String>,
  message: Option<String>,
  marker: Option<LogMarker>,
  mdc: Mdc,
}

impl Warning {
  /// Creates a warning event without a cause.
  ///
  /// Mirrors `Warning(logSource, logClass, message)`.
  pub fn new(log_source: String, log_class: i32, message: &str) -> Self {
    Self::without_cause(log_source, log_class, Some(message))
  }

  /// Creates a warning event without a cause whose message may be absent.
  ///
  /// Mirrors `LogEvent(WarningLevel, logSource, logClass, message)` with a
  /// `message` that may be `null`, as `logFailure` passes `cause.getMessage`
  /// for a resumed failure (FaultHandling.scala:404-420).
  pub(crate) fn without_cause(log_source: String, log_class: i32, message: Option<&str>) -> Self {
    Self {
      origin: EventOrigin::now(),
      cause_kind: LoggedCause::Absent,
      cause: None,
      cause_message: None,
      cause_type_id: None,
      cause_is_no_stack_trace: false,
      log_source,
      log_class,
      actor_log_class: None,
      logger_name: None,
      message: message.map(ToString::to_string),
      marker: None,
      mdc: empty_mdc(),
    }
  }

  /// Creates a warning event whose cause is `cause` and whose diagnostic
  /// context is `mdc`.
  ///
  /// Mirrors `Warning4(logSource, logClass, message, mdc, marker, cause)`, which
  /// Pekko also exposes as `Warning(logSource, logClass, message, mdc)` when the
  /// cause is the last argument a test passes. The type of the cause is kept,
  /// so a filter can compare it as Pekko compares the cause's class.
  pub fn with_cause<C>(cause: C, log_source: String, log_class: i32, message: &str, mdc: Mdc) -> Self
  where
    C: fmt::Debug + 'static,
  {
    Self::with_borrowed_cause(&cause, log_source, log_class, message, mdc)
  }

  /// [`Self::with_cause`] for a cause that the caller drops, which is code of the user.
  pub(crate) fn with_borrowed_cause<C>(cause: &C, log_source: String, log_class: i32, message: &str, mdc: Mdc) -> Self
  where
    C: fmt::Debug + 'static,
  {
    Self {
      origin: EventOrigin::now(),
      cause_kind: LoggedCause::Real,
      cause: Some(format!("{:?}", cause)),
      cause_message: None,
      cause_type_id: Some(TypeId::of::<C>()),
      cause_is_no_stack_trace: FailureCause::value_leaves_out_stack_trace(cause),
      log_source,
      log_class,
      actor_log_class: None,
      logger_name: None,
      message: Some(message.to_string()),
      marker: None,
      mdc,
    }
  }

  /// Returns this event for a cause that is a
  /// [`NoStackTrace`](crate::kernel::actor::supervision::NoStackTrace).
  #[must_use]
  pub(crate) const fn without_stack_trace(mut self) -> Self {
    self.cause_is_no_stack_trace = true;
    self
  }

  /// Creates a warning event carrying the cause metadata and type from `cause`.
  pub fn with_failure_cause(cause: &FailureCause, log_source: String, log_class: i32, message: &str) -> Self {
    let cause_name = Some(cause.logged_name().to_string());
    let cause_message = cause.message().map(ToString::to_string);
    Self {
      origin: EventOrigin::now(),
      cause_kind: LoggedCause::Real,
      cause: cause_name,
      cause_message,
      cause_type_id: cause.type_id(),
      cause_is_no_stack_trace: cause.leaves_out_stack_trace(),
      log_source,
      log_class,
      actor_log_class: None,
      logger_name: None,
      message: Some(message.to_string()),
      marker: None,
      mdc: empty_mdc(),
    }
  }

  /// Returns this event with `message` as the message of its cause.
  pub(crate) fn with_cause_message(mut self, message: String) -> Self {
    self.cause_message = Some(message);
    self
  }

  /// Returns this event carrying `marker`.
  #[must_use]
  pub fn with_marker(mut self, marker: LogMarker) -> Self {
    self.marker = Some(marker);
    self
  }

  /// Returns this event without a message, keeping its source and
  /// diagnostics.
  ///
  /// Mirrors a `Warning` built with a `null` message, which Pekko allows
  /// since the message "may be any object or null" (Logging.scala:765).
  #[must_use]
  pub fn without_message(mut self) -> Self {
    self.message = None;
    self
  }

  /// Returns the marker this event carries, if any.
  pub const fn marker(&self) -> Option<&LogMarker> {
    self.marker.as_ref()
  }

  /// Attaches the publisher's diagnostic context and source actor type.
  #[must_use]
  pub fn with_diagnostics(mut self, mdc: Mdc, actor_log_class: Option<ActorLogClass>) -> Self {
    self.mdc = mdc;
    self.actor_log_class = actor_log_class;
    self
  }

  /// Attaches an explicit logger name to this event.
  #[must_use]
  pub fn with_logger_name(mut self, logger_name: String) -> Self {
    self.logger_name = Some(logger_name);
    self
  }
}

impl LogEvent for Warning {
  fn level(&self) -> LogLevel {
    LogLevel::Warning
  }

  fn log_source(&self) -> &str {
    &self.log_source
  }

  fn log_class(&self) -> i32 {
    self.log_class
  }

  fn actor_log_class(&self) -> Option<ActorLogClass> {
    self.actor_log_class
  }

  fn logger_name(&self) -> Option<&str> {
    self.logger_name.as_deref()
  }

  fn message(&self) -> Option<&str> {
    self.message.as_deref()
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn timestamp(&self) -> Option<i64> {
    self.origin.timestamp()
  }

  fn uptime(&self) -> Option<Duration> {
    self.origin.uptime()
  }

  fn thread_name(&self) -> Option<&str> {
    self.origin.thread_name()
  }

  fn context_id(&self) -> Option<usize> {
    self.origin.context_id()
  }

  fn logged_cause(&self) -> LoggedCause {
    self.cause_kind
  }

  fn cause_name(&self) -> Option<&str> {
    self.cause.as_deref()
  }

  fn cause_message(&self) -> Option<&str> {
    self.cause_message.as_deref()
  }

  fn cause_type_id(&self) -> Option<TypeId> {
    self.cause_type_id
  }

  fn cause_is_no_stack_trace(&self) -> bool {
    self.cause_is_no_stack_trace
  }

  fn marker(&self) -> Option<&LogMarker> {
    Warning::marker(self)
  }
}
