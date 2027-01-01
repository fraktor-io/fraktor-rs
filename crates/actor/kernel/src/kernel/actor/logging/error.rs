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

//! The error event.

use alloc::format;
use alloc::string::String;
use alloc::string::ToString;
use core::any::{self, Any, TypeId};
use core::fmt;
use core::time::Duration;

use fraktor_actor_domain::event::{LoggedCause, StackTraceDecision};
use fraktor_actor_domain::supervision::SupervisionFailureKind;
use fraktor_actor_port::execution_host;
use fraktor_actor_port::PanicPayload;

use crate::kernel::actor::logging::empty_mdc;
use crate::kernel::actor::logging::event_origin::EventOrigin;
use crate::kernel::actor::logging::log_event::LogEvent;
use crate::kernel::actor::logging::log_level::LogLevel;
use crate::kernel::actor::logging::ActorLogClass;
use crate::kernel::actor::logging::LogMarker;
use crate::kernel::actor::logging::Mdc;
use crate::kernel::actor::supervision::{CauseReadBusy, ErrorCause, FailureCause};
use crate::kernel::drop_one_by_one::{DropOneByOne, FailureChain};
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::sync::Arc;

/// An error event.
///
/// Mirrors `org.apache.pekko.event.Logging.Error`. Pekko keeps the cause as a
/// `Throwable`; the port keeps the name the executor reports and, when the
/// failure raised one, the concrete value itself. A payload that is only
/// `Send` stays with the event and is lent out one reader at a time, so a
/// subscriber can tell an absent value and a value of another type apart from
/// one that is in use.
///
/// Each constructor records whether the event has a cause, as Pekko tells
/// `Error.NoCause` from any other `Throwable` by identity
/// (Logging.scala:1166). The name of a cause never decides it, so a cause that
/// is called `NoCause` is a cause like any other.
#[derive(Clone)]
pub struct Error {
  origin: EventOrigin,
  cause_kind: LoggedCause,
  cause: Option<String>,
  cause_message: Option<String>,
  cause_value: Option<ErrorCause>,
  cause_is_no_stack_trace: bool,
  cause_stack_trace: Option<Arc<dyn fmt::Display + Send + Sync>>,
  nested_cause: Option<FailureCause>,
  log_source: String,
  log_class: i32,
  actor_log_class: Option<ActorLogClass>,
  logger_name: Option<String>,
  message: Option<String>,
  marker: Option<LogMarker>,
  mdc: Mdc,
}

impl Error {
  /// Creates an error event without a cause.
  ///
  /// Mirrors `Error(logSource, logClass, message)`, which supplies
  /// `Error.NoCause` as the cause.
  pub fn new(log_source: String, log_class: i32, message: &str) -> Self {
    Self::without_cause(log_source, log_class, Some(message))
  }

  /// Creates an error event without a cause whose message may be absent.
  ///
  /// Mirrors `Error(logSource, logClass, message)` with a `message` that may
  /// be `null`, as the dispatcher's failure report passes `getMessage`.
  pub(crate) fn without_cause(log_source: String, log_class: i32, message: Option<&str>) -> Self {
    Self {
      origin: EventOrigin::now(),
      cause_kind: LoggedCause::NoCause,
      cause: None,
      cause_message: None,
      cause_value: None,
      cause_is_no_stack_trace: false,
      cause_stack_trace: None,
      nested_cause: None,
      log_source,
      log_class,
      actor_log_class: None,
      logger_name: None,
      message: message.map(ToString::to_string),
      marker: None,
      mdc: empty_mdc(),
    }
  }

  /// Creates an error event whose cause is `cause`.
  ///
  /// Mirrors `Error(cause, logSource, logClass, message)`; the name of the
  /// cause stands in for the `Throwable` itself. The type of `cause` decides
  /// whether the event has a stack trace, and its `Debug` text does not. `cause`
  /// may borrow, so its value cannot be asked: an
  /// [`ActorError`](crate::kernel::actor::supervision::ActorError) that is a
  /// [`NoStackTrace`](crate::kernel::actor::supervision::NoStackTrace) keeps its mark in
  /// [`with_failure_cause`](Self::with_failure_cause), not here.
  pub fn with_cause<C>(cause: C, log_source: String, log_class: i32, message: &str) -> Self
  where
    C: fmt::Debug,
  {
    let cause_name = format!("{:?}", cause);
    let cause_is_no_stack_trace = FailureCause::name_leaves_out_stack_trace(any::type_name::<C>());
    Self {
      origin: EventOrigin::now(),
      cause_kind: LoggedCause::Real,
      cause: Some(cause_name),
      cause_message: None,
      cause_value: None,
      cause_is_no_stack_trace,
      cause_stack_trace: stack_trace_unless(cause_is_no_stack_trace),
      nested_cause: None,
      log_source,
      log_class,
      actor_log_class: None,
      logger_name: None,
      message: Some(message.to_string()),
      marker: None,
      mdc: empty_mdc(),
    }
  }

  /// Creates an error event whose cause is named `cause_name` exactly.
  ///
  /// Mirrors `Error(cause, logSource, logClass, message)` for a cause whose
  /// runtime class is already known by name, as the executor knows the class
  /// of the exception that Pekko would throw for a failing actor. Unlike
  /// [`Error::with_cause`], the name is not passed through `Debug`, so it is
  /// compared and reported as written.
  pub fn with_cause_name(cause_name: &str, log_source: String, log_class: i32, message: &str) -> Self {
    Self::with_cause_and_message(cause_name.to_string(), None, log_source, log_class, Some(message))
  }

  /// Creates an error event whose cause is named `cause_name` and whose cause
  /// message is `cause_message`.
  ///
  /// Mirrors `Error(cause, logSource, logClass, message)` for a caller that can
  /// read `cause.getMessage`: the cause name is what the filter compares, and
  /// `cause_message` is the cause's `Display` text. Both are passed already
  /// rendered, so this constructor does not take the cause itself. Either
  /// message is `None` where Pekko's is `null`, as `logFailure` passes
  /// `cause.getMessage` (FaultHandling.scala:404-420).
  pub(crate) fn with_cause_and_message(
    cause_name: String,
    cause_message: Option<String>,
    log_source: String,
    log_class: i32,
    message: Option<&str>,
  ) -> Self {
    let cause_is_no_stack_trace = FailureCause::name_leaves_out_stack_trace(&cause_name);
    Self {
      origin: EventOrigin::now(),
      cause_kind: LoggedCause::Real,
      cause: Some(cause_name),
      cause_message,
      cause_value: None,
      cause_is_no_stack_trace,
      cause_stack_trace: stack_trace_unless(cause_is_no_stack_trace),
      nested_cause: None,
      log_source,
      log_class,
      actor_log_class: None,
      logger_name: None,
      message: message.map(ToString::to_string),
      marker: None,
      mdc: empty_mdc(),
    }
  }

  /// Creates what [`with_cause_and_message`](Self::with_cause_and_message) does for a failure
  /// whose value `payload` was caught, and keeps that value as the cause.
  ///
  /// The event asks the execution host for the time, the thread and the stack, and a host may
  /// panic. So the value goes into an [`ErrorCause`] first, whose drop keeps a panic inside. Two
  /// panics at once would end the process.
  pub(crate) fn with_caught_payload(
    cause_name: String,
    cause_message: Option<String>,
    log_source: String,
    log_class: i32,
    message: Option<&str>,
    payload: Option<PanicPayload>,
  ) -> Self {
    let cause = payload.map(ErrorCause::from_payload);
    let error = Self::with_cause_and_message(cause_name, cause_message, log_source, log_class, message);
    match cause {
      | Some(cause) => error.with_captured_cause(cause),
      | None => error,
    }
  }

  /// Returns this event carrying `marker`.
  #[must_use]
  pub fn with_marker(mut self, marker: LogMarker) -> Self {
    self.marker = Some(marker);
    self
  }

  /// Returns this event without a message, keeping its cause, source and
  /// diagnostics.
  ///
  /// Mirrors an `Error` built with a `null` message, which Pekko allows
  /// since the message "may be any object or null" (Logging.scala:765).
  #[must_use]
  pub fn without_message(mut self) -> Self {
    self.message = None;
    self
  }

  /// Creates an error event carrying the cause metadata and value from
  /// `cause`.
  ///
  /// The class of `cause` decides whether the event has a stack trace, as
  /// `Logging.stackTraceFor` tests the class of the `Throwable`
  /// (Logging.scala:1165-1174). The message of `cause` does not decide it.
  pub fn with_failure_cause(cause: &FailureCause, log_source: String, log_class: i32, message: &str) -> Self {
    let cause_name = Some(cause.logged_name().to_string());
    let cause_message = cause.message().map(ToString::to_string);
    let cause_is_no_stack_trace = cause.leaves_out_stack_trace();
    Self {
      origin: EventOrigin::now(),
      cause_kind: LoggedCause::Real,
      cause: cause_name,
      cause_message,
      cause_value: cause.value().cloned(),
      cause_is_no_stack_trace,
      cause_stack_trace: stack_trace_unless(cause_is_no_stack_trace),
      nested_cause: cause.cause().cloned(),
      log_source,
      log_class,
      actor_log_class: None,
      logger_name: None,
      message: Some(message.to_string()),
      marker: None,
      mdc: empty_mdc(),
    }
  }

  /// Creates an error event that keeps `cause` itself, so a subscriber can
  /// compare the delivered cause with the sent one by identity.
  ///
  /// Mirrors `Error(cause, logSource, logClass, message)` for the cause-carrying
  /// entry of the logger: the cause name and message are still rendered for a
  /// filter, and the shared cause is kept for the original's `assertSame`.
  pub(crate) fn with_shared_cause<C>(cause: Arc<C>, log_source: String, log_class: i32, message: &str) -> Self
  where
    C: fmt::Debug + fmt::Display + Send + Sync + 'static,
  {
    let cause_name = format!("{:?}", cause);
    let cause_is_no_stack_trace = FailureCause::value_leaves_out_stack_trace(cause.as_ref());
    let nested_cause = ErrorCause::own_cause(cause.as_ref()).cloned().map(FailureCause::from_actor_error);
    Self {
      origin: EventOrigin::now(),
      cause_kind: LoggedCause::Real,
      cause: Some(cause_name),
      cause_message: Some(format!("{}", cause)),
      cause_value: Some(ErrorCause::from_shared_arc(cause)),
      cause_is_no_stack_trace,
      cause_stack_trace: stack_trace_unless(cause_is_no_stack_trace),
      nested_cause,
      log_source,
      log_class,
      actor_log_class: None,
      logger_name: None,
      message: Some(message.to_string()),
      marker: None,
      mdc: empty_mdc(),
    }
  }

  /// Returns this event without the stack trace of its cause, which is a
  /// [`NoStackTrace`](crate::kernel::actor::supervision::NoStackTrace).
  #[must_use]
  pub(crate) fn without_stack_trace(mut self) -> Self {
    self.cause_is_no_stack_trace = true;
    self.cause_stack_trace = None;
    self
  }

  /// Returns this event carrying `cause` as the concrete value the failure
  /// threw.
  ///
  /// Mirrors `Error(cause, logSource, logClass, message)` for a cause that has
  /// a value: the name of the event's cause stays what the executor reported,
  /// and the value itself is kept so a subscriber can read it and its
  /// `TypeId`. The failure below the value becomes the nested cause.
  #[must_use]
  pub(crate) fn with_captured_cause(self, cause: ErrorCause) -> Self {
    self.with_captured_cause_of(SupervisionFailureKind::MessageHandling, cause)
  }

  /// Returns this event carrying `cause` as the concrete value that a failure
  /// of `kind` kept.
  ///
  /// The executor reports a panic with an unregistered type as a boxed `Any`,
  /// so the value itself decides here whether the event has a stack trace, as
  /// `Logging.stackTraceFor` tests the class of the `Throwable`
  /// (Logging.scala:1165-1174). A `kind` that Pekko raises as a wrapper decides
  /// before the value that the wrapper was raised around.
  #[must_use]
  pub(crate) fn with_captured_cause_of(mut self, kind: SupervisionFailureKind, cause: ErrorCause) -> Self {
    if StackTraceDecision::leaves_out(kind, cause.payload()) {
      self = self.without_stack_trace();
    }
    self.nested_cause = cause.below().cloned();
    self.cause_kind = LoggedCause::Real;
    self.cause_value = Some(cause);
    self
  }

  /// Returns this event with `nested` as the failure that its cause was raised
  /// around.
  ///
  /// Mirrors the `getCause` of a wrapper such as `PostRestartException`
  /// (`Actor.scala:253-258`). The value that such an event captures is the
  /// wrapped one, so [`with_captured_cause`](Self::with_captured_cause) alone
  /// would leave the wrapped failure out.
  #[must_use]
  pub(crate) fn with_nested_cause(mut self, nested: Option<FailureCause>) -> Self {
    self.nested_cause = nested;
    self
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

  /// Returns the shared cause this event carries, if it was built with one.
  ///
  /// Mirrors `LogEventWithCause.cause`: the original compares the delivered
  /// cause with the sent one by identity, so the shared cause is returned
  /// rather than a copy, and a subscriber downcasts it to the type it sent. A
  /// cause that is only `Send` has no shared pointer and answers `None`, since
  /// the event itself must stay `Send + Sync`.
  pub fn cause(&self) -> Option<Arc<dyn Any + Send + Sync>> {
    self.cause_value.as_ref().and_then(ErrorCause::shared)
  }

  /// Returns whether the cause value of this event has the concrete type `T`.
  ///
  /// Mirrors the `throwable.isInstance(cause)` test of Pekko's `ErrorFilter`
  /// where `T` is the class the filter names: a custom value a failing actor
  /// threw is matched by the exact type it carries. The type is captured with
  /// the value, so this answers while another call holds the value.
  pub fn is_cause<T: 'static>(&self) -> bool {
    self.cause_value.as_ref().is_some_and(ErrorCause::is::<T>)
  }

  /// Borrows the cause value as `&T` when it has the concrete type `T`, and
  /// calls `f` with it.
  ///
  /// Mirrors `LogEventWithCause.cause` for a subscriber that reads the value
  /// itself rather than its name, and tells the states Rust adds to the
  /// original apart:
  ///
  /// - `Ok(None)` when the event carries no value, or a value of another type.
  /// - `Err(CauseReadBusy)` when a value of type `T` is present but another
  ///   call already holds it.
  /// - `Ok(Some(r))` with what `f` returned, once the value is put back.
  ///
  /// A cause that is only `Send` is taken out of its slot for the call, so `f`
  /// runs outside the lock. A read made from inside `f` on this event or on a
  /// clone answers `Ok(None)` for another type and `Err(CauseReadBusy)` for
  /// `T`; `is_cause` and `cause_type_id` keep answering from the captured
  /// type.
  ///
  /// # Errors
  ///
  /// Returns [`CauseReadBusy`] when the value has type `T` and another call
  /// holds it.
  pub fn with_cause_ref<T: 'static, R>(&self, f: impl FnOnce(&T) -> R) -> Result<Option<R>, CauseReadBusy> {
    match &self.cause_value {
      | Some(cause) => cause.with_ref::<T, R>(f),
      | None => Ok(None),
    }
  }

  /// Returns the marker this event carries, if any.
  ///
  /// Mirrors `Error3.marker`.
  pub const fn marker(&self) -> Option<&LogMarker> {
    self.marker.as_ref()
  }

  /// Returns the cause's `Display` text, if the event was built with one.
  pub fn cause_message(&self) -> Option<&str> {
    self.cause_message.as_deref()
  }
}

impl LogEvent for Error {
  fn level(&self) -> LogLevel {
    LogLevel::Error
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

  fn cause_stack_trace(&self) -> Option<&(dyn fmt::Display + Send + Sync)> {
    self.cause_stack_trace.as_deref()
  }

  fn cause_is_no_stack_trace(&self) -> bool {
    self.cause_is_no_stack_trace
  }

  fn nested_cause(&self) -> Option<&FailureCause> {
    self.nested_cause.as_ref()
  }

  fn marker(&self) -> Option<&LogMarker> {
    Error::marker(self)
  }

  fn cause_type_id(&self) -> Option<TypeId> {
    self.cause_value.as_ref().map(ErrorCause::type_id)
  }
}

/// Lets go of the cause, and then of each failure below it, one value at a time.
///
/// The last owner of an event may be a logger, a subscriber or a queue, which knows nothing of the
/// value in it. The drop of that value is code of the user, so a panic of it stays inside here.
/// Pekko leaves the `Throwable` to the garbage collector, which fails nobody.
impl Drop for Error {
  fn drop(&mut self) {
    // The event holds the failure below the cause too. So no value goes in the unwind of the one
    // above it, where a second panic would end the process.
    if let Some(value) = self.cause_value.take() {
      ignore_unwind(|| drop(value));
    }
    drop(DropOneByOne(FailureChain::new(self.nested_cause.take())));
  }
}

/// Captures the caller's stack, or returns `None` for a cause that is a
/// `NoStackTrace`, and on a host that cannot walk its stack.
fn stack_trace_unless(is_no_stack_trace: bool) -> Option<Arc<dyn fmt::Display + Send + Sync>> {
  if is_no_stack_trace {
    return None;
  }
  execution_host().capture_stack_trace().map(Arc::from)
}
