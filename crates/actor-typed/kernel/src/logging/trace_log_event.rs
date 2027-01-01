// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed-layer `TRACE` log event published to the system event stream.

use alloc::string::{String, ToString};
use core::{any::TypeId, time::Duration};

use fraktor_actor_kernel::kernel::actor::{
  logging::{empty_mdc, event_origin::EventOrigin, ActorLogClass, LogMarker, Mdc},
  supervision::FailureCause,
};

use crate::logging::LogLevel;

/// A `TRACE`-level log event published by a typed actor logger.
///
/// Classic Pekko `Logging` only defines four event levels (`Error`, `Warning`,
/// `Info`, `Debug`), while typed actors log through SLF4J which also supports
/// `Level.TRACE`. Publishing this dedicated typed event to the kernel
/// `EventStream` lets typed subscribers and `LoggingTestKit::trace` observe
/// `TRACE` entries without altering classic 4-level logging semantics.
#[derive(Clone, Debug)]
pub struct TraceLogEvent {
  origin: EventOrigin,
  cause_name: Option<String>,
  cause_message: Option<String>,
  cause_type_id: Option<TypeId>,
  cause_is_no_stack_trace: bool,
  log_source: String,
  actor_log_class: Option<ActorLogClass>,
  logger_name: Option<String>,
  message: String,
  marker: Option<LogMarker>,
  mdc: Mdc,
}

impl TraceLogEvent {
  /// Creates a `TRACE` log event without a cause.
  pub fn new(log_source: String, message: &str) -> Self {
    Self {
      origin: EventOrigin::now(),
      cause_name: None,
      cause_message: None,
      cause_type_id: None,
      cause_is_no_stack_trace: false,
      log_source,
      actor_log_class: None,
      logger_name: None,
      message: message.to_string(),
      marker: None,
      mdc: empty_mdc(),
    }
  }

  /// Creates a `TRACE` log event carrying cause metadata from `cause`.
  ///
  /// The event names the cause by [`FailureCause::logged_name`], as the events of
  /// the other levels do.
  pub fn with_failure_cause(cause: &FailureCause, log_source: String, message: &str) -> Self {
    let cause_name = cause.logged_name().to_string();
    let cause_message = cause.message().map(ToString::to_string);
    Self {
      origin: EventOrigin::now(),
      cause_name: Some(cause_name),
      cause_message,
      cause_type_id: cause.type_id(),
      cause_is_no_stack_trace: cause.leaves_out_stack_trace(),
      log_source,
      actor_log_class: None,
      logger_name: None,
      message: message.to_string(),
      marker: None,
      mdc: empty_mdc(),
    }
  }

  /// Attaches `marker` to this event.
  #[must_use]
  pub fn with_marker(mut self, marker: LogMarker) -> Self {
    self.marker = Some(marker);
    self
  }

  /// Attaches diagnostic context and source actor type metadata.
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

  /// Returns [`LogLevel::Trace`].
  pub const fn level(&self) -> LogLevel {
    LogLevel::Trace
  }

  /// Returns the source of this event.
  pub fn log_source(&self) -> &str {
    &self.log_source
  }

  /// Returns the concrete type of the source actor when known.
  pub const fn actor_log_class(&self) -> Option<ActorLogClass> {
    self.actor_log_class
  }

  /// Returns the explicit logger name set on this event, if any.
  pub fn logger_name(&self) -> Option<&str> {
    self.logger_name.as_deref()
  }

  /// Returns the message of this event.
  pub fn message(&self) -> &str {
    &self.message
  }

  /// Returns the diagnostic context entries carried by this event.
  pub const fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  /// Returns the wall-clock timestamp in milliseconds since Unix epoch, if known.
  pub const fn timestamp(&self) -> Option<i64> {
    self.origin.timestamp()
  }

  /// Returns the time of the host's monotonic clock this event was made at,
  /// which stands in for the [`timestamp`](Self::timestamp) on a host without a
  /// wall clock.
  pub const fn uptime(&self) -> Option<Duration> {
    self.origin.uptime()
  }

  /// Returns the thread name where this event was created, if known.
  pub fn thread_name(&self) -> Option<&str> {
    self.origin.thread_name()
  }

  /// Returns the id of the execution context this event was created in, which
  /// stands in for the [`thread_name`](Self::thread_name) on a host that cannot
  /// name the thread.
  pub const fn context_id(&self) -> Option<usize> {
    self.origin.context_id()
  }

  /// Returns the marker attached to this event, if any.
  pub const fn marker(&self) -> Option<&LogMarker> {
    self.marker.as_ref()
  }

  /// Returns the name of the marker attached to this event, if any.
  pub fn marker_name(&self) -> Option<&str> {
    self.marker.as_ref().map(LogMarker::name)
  }

  /// Returns the cause name, if this event carries a cause.
  pub fn cause_name(&self) -> Option<&str> {
    self.cause_name.as_deref()
  }

  /// Returns the cause message, if this event carries one.
  pub fn cause_message(&self) -> Option<&str> {
    self.cause_message.as_deref()
  }

  /// Returns the concrete `TypeId` of the cause, if known.
  pub const fn cause_type_id(&self) -> Option<TypeId> {
    self.cause_type_id
  }

  /// Returns whether the cause is a `NoStackTrace`, as
  /// [`LogEvent::cause_is_no_stack_trace`](fraktor_actor_kernel::kernel::actor::logging::LogEvent::cause_is_no_stack_trace)
  /// tells it.
  pub const fn cause_is_no_stack_trace(&self) -> bool {
    self.cause_is_no_stack_trace
  }
}
