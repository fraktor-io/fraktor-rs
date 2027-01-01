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

//! The logger that publishes a formatted log event.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::string::ToString;
use core::any::Any;
use core::fmt;
use core::mem;

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::filter::DefaultLoggingFilter;
use crate::kernel::actor::logging::filter::LoggingFilter;
use crate::kernel::actor::logging::{
  empty_mdc, ActorLogClass, Debug, Error, Info, LogClass, LogEvent, LogLevel, LogMarker, Mdc, Warning,
};
use crate::kernel::actor::supervision::{ErrorCause, FailureCause, NoStackTrace};
use crate::kernel::actor::ActorContext;
use crate::kernel::event::EventStream;
use crate::kernel::event::EventStreamBus;
use crate::kernel::event::EventStreamBusWeak;
use crate::kernel::execution_host::with_quiet_drop;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

/// Publishes a formatted log event on an event stream.
///
/// Mirrors `org.apache.pekko.event.LoggingAdapter` together with
/// `DiagnosticLoggingAdapter`: it is built from an event stream, a log source
/// and a log class, formats a template with its arguments at one level, and
/// holds a diagnostic context that a later call may replace or clear.
///
/// Pekko reaches the adapter through `Logging.getLogger(system, this)` and mixes
/// the arity overloads `error(message)` and `error(template, arg)`. Rust has no
/// same-name arity overloads, so this adapter has one entry for every level and
/// argument count: [`LogPublisher::log`] takes the level, the template and one
/// slice of arguments. An empty slice is the plain message. The entries that carry
/// a cause are separate, as only an error and a warning have one in Pekko:
/// [`LogPublisher::error`] and [`LogPublisher::warning_with_cause`].
///
/// The arguments are one generic slice of `fmt::Display`, so a caller passes a
/// primitive array such as `[10_i32, 20, 30]` by reference without erasing the
/// element type, and a heterogeneous array of `&dyn fmt::Display` values
/// directly.
///
/// Direct subscribers receive the events they subscribe to at every level.
/// [`EventStream::set_log_level`] controls the subscriptions of default loggers.
///
/// The publisher holds a weak reference to the shared subscription table,
/// allowing a `Props` factory to capture it. Publishing stops when the last
/// strong reference to the table is dropped. An unsubscriber can keep the
/// table alive after the last [`EventStream`] handle is dropped.
pub struct LogPublisher {
  bus: EventStreamBusWeak,
  log_source: String,
  log_class: LogClass,
  actor_log_class: Option<ActorLogClass>,
  logger_name: Option<String>,
  mdc: Mdc,
  /// The context of an actor's publisher, which the actor's `LoggingReceive`
  /// reads when it logs; `None` until the publisher is bound to an actor. Only
  /// the bound publisher itself writes it: a clone does not share it.
  actor_mdc: Option<Arc<LockCell<Mdc>>>,
  filter: Option<Arc<dyn LoggingFilter>>,
}

impl Clone for LogPublisher {
  /// Copies the publisher with its own context.
  ///
  /// A copy publishes to the same stream with the same source and the same
  /// context, but changing the copy's context does not change the original's,
  /// and the copy is not the logger the actor's `LoggingReceive` reads.
  fn clone(&self) -> Self {
    Self {
      bus: self.bus.clone(),
      log_source: self.log_source.clone(),
      log_class: self.log_class,
      actor_log_class: self.actor_log_class,
      logger_name: self.logger_name.clone(),
      mdc: self.mdc.clone(),
      actor_mdc: None,
      filter: self.filter.clone(),
    }
  }
}

impl LogPublisher {
  /// Creates a publisher that publishes on `event_stream`.
  ///
  /// Mirrors `Logging.getLogger(system, source)`: the source is reported as the
  /// source of every event, and the log class is carried unchanged. The
  /// diagnostic context starts empty, as Pekko's adapter starts without one.
  ///
  /// Borrows the stream to obtain a weak reference to its subscription table.
  /// Calls to [`Self::log`] and [`Self::error`] deliver events while the stream
  /// or another strong owner keeps that table alive.
  ///
  /// Mirrors `Logging(bus, logSource)`, whose `BusLogging` asks a
  /// `DefaultLoggingFilter` over the bus's level, not the system's filter.
  pub fn new(event_stream: &EventStream, log_source: &str, log_class: LogClass) -> Self {
    let filter: Box<dyn LoggingFilter> = Box::new(DefaultLoggingFilter::new(event_stream));
    Self::with_filter(event_stream, log_source, log_class, Arc::from(filter))
  }

  /// Creates a publisher for `event_stream` that asks `filter` before it
  /// publishes.
  ///
  /// Mirrors `new BusLogging(eventStream, logSource, logClass, logFilter)`,
  /// which `ActorSystemImpl` makes for its own `log`
  /// (`ActorSystem.scala:991-994`). `Logging(system, source)` passes the filter of
  /// the system, which [`EventStream::logging_filter`] returns.
  pub fn with_filter(
    event_stream: &EventStream,
    log_source: &str,
    log_class: LogClass,
    filter: Arc<dyn LoggingFilter>,
  ) -> Self {
    Self {
      bus: event_stream.downgrade(),
      log_source: log_source.to_string(),
      log_class,
      actor_log_class: None,
      logger_name: None,
      mdc: empty_mdc(),
      actor_mdc: None,
      filter: Some(filter),
    }
  }

  /// Associates a concrete source actor type with events from this publisher.
  #[must_use]
  pub fn with_actor_log_class(mut self, actor_log_class: Option<ActorLogClass>) -> Self {
    self.actor_log_class = actor_log_class;
    self
  }

  /// Attaches an explicit logger name to every event published by this publisher.
  #[must_use]
  pub fn with_logger_name(mut self, logger_name: impl Into<String>) -> Self {
    self.logger_name = Some(logger_name.into());
    self
  }

  /// Replaces the explicit logger name attached to subsequent events.
  pub fn set_logger_name(&mut self, logger_name: impl Into<String>) {
    self.logger_name = Some(logger_name.into());
  }

  /// Returns the source label carried by events from this publisher.
  #[must_use]
  pub fn log_source(&self) -> &str {
    &self.log_source
  }

  /// Returns the concrete actor type attached to events from this publisher, if any.
  #[must_use]
  pub const fn actor_log_class(&self) -> Option<ActorLogClass> {
    self.actor_log_class
  }

  /// Returns the explicit logger name attached to events from this publisher, if any.
  #[must_use]
  pub fn logger_name(&self) -> Option<&str> {
    self.logger_name.as_deref()
  }

  /// Returns the publisher's diagnostic context map.
  #[must_use]
  pub const fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  /// Creates the publisher of a part of `system` that is no actor.
  ///
  /// Mirrors `Logging.withMarker(system, source)`, which names the system behind the source and asks the
  /// filter of the system. The publisher does not keep the system alive.
  pub(crate) fn for_system(system: &ActorSystem, source: &str) -> Self {
    let guardian = system.guardian();
    let path = guardian.path();
    let log_source = format!("{source}({}://{})", path.root().address().protocol(), system.name());
    let event_stream = system.event_stream();
    Self::with_filter(&event_stream, &log_source, LogClass::new(0), event_stream.logging_filter())
  }

  /// Creates the publisher of the running actor, as `ActorLogging` gives one to an actor.
  ///
  /// Mirrors `Logging(context.system, this)` (`Actor.scala:348`). The source is the path of the actor with the
  /// default address of the provider (`LogSource.fromActorRef`, `Logging.scala:339-347`), so the events of a
  /// system with remoting name its host and port. While the transport of the provider has no address yet, the
  /// source is the plain path, which has neither. The publisher asks the filter of the system.
  ///
  /// The log of a [`DiagnosticActorLogging`](crate::kernel::actor::DiagnosticActorLogging) actor stands for
  /// `Logging(this)` instead, whose source is the path without that address (`Logging.scala:655-659`).
  ///
  /// The events of a publisher of a system without an event stream reach no one.
  ///
  /// # Panics
  ///
  /// Panics when the actor system is gone, because the context does not keep it alive.
  pub fn for_actor(context: &ActorContext<'_>) -> Self {
    let executor = context.system().upgrade();
    let path = context.self_ref().path();
    let address = executor.provider().default_address();
    let log_source = address.map_or_else(|| path.to_string(), |address| path.to_string_with_address(address));
    let Some(event_stream) = context.event_stream() else {
      return Self { log_source, ..Self::unbound() };
    };
    let filter = event_stream.logging_filter();
    Self::with_filter(&event_stream, &log_source, LogClass::ACTOR, filter)
      .with_actor_log_class(context.actor_log_class())
  }

  /// Takes the filter out, the one thing of a system that a publisher holds strongly.
  ///
  /// Give it back with [`Self::asking`] before the publisher logs again: without a
  /// filter it publishes every level.
  pub(crate) fn split_filter(mut self) -> (Self, Option<Arc<dyn LoggingFilter>>) {
    let filter = self.filter.take();
    (self, filter)
  }

  /// Returns the publisher with `filter` as the one it asks.
  pub(crate) fn asking(mut self, filter: Arc<dyn LoggingFilter>) -> Self {
    self.filter = Some(filter);
    self
  }

  /// Creates a publisher that is not yet bound to a stream.
  ///
  /// `Props::diagnostic` hands it to the factory before the actor has a
  /// context. Until [`Self::bind_to_actor`] runs, its events reach no one.
  pub(crate) fn unbound() -> Self {
    Self {
      bus: EventStreamBus::new().downgrade(),
      log_source: String::new(),
      log_class: LogClass::ACTOR,
      actor_log_class: None,
      logger_name: None,
      mdc: empty_mdc(),
      actor_mdc: None,
      filter: None,
    }
  }

  /// Binds the publisher to `event_stream` with the actor's path and concrete type.
  ///
  /// The numeric class is the one the executor gives the events an actor raises.
  /// A system without a stream leaves the publisher unbound. A bound publisher
  /// asks the system's logging filter, as `Logging(actor)` passes
  /// `system.logFilter` to its `BusLogging`.
  pub(crate) fn bind_to_actor(
    &mut self,
    event_stream: Option<&EventStream>,
    log_source: &str,
    actor_log_class: ActorLogClass,
  ) {
    if let Some(event_stream) = event_stream {
      self.bus = event_stream.downgrade();
      self.filter = Some(event_stream.logging_filter());
    }
    self.log_source = log_source.to_string();
    self.log_class = LogClass::ACTOR;
    self.actor_log_class = Some(actor_log_class);
    if self.actor_mdc.is_none() {
      self.actor_mdc =
        Some(Arc::new(LockCell::new(SpinLockFactory.new_lock(), "LogPublisher::actor_mdc", self.mdc.clone())));
    }
  }

  /// Returns the context this publisher shares with its actor's
  /// `LoggingReceive`, once it is bound to the actor.
  pub(crate) fn actor_mdc(&self) -> Option<Arc<LockCell<Mdc>>> {
    self.actor_mdc.clone()
  }

  /// Replaces the diagnostic context that later events carry.
  ///
  /// Mirrors `DiagnosticLoggingAdapter.setMDC`. Pekko's adapter takes the map
  /// or `null`, and its `clearMDC` sets an empty map rather than a null one, so
  /// both inputs the caller can give here normalize to the same empty context:
  /// `Some` installs the given map, an explicit empty map installs an empty
  /// context, and `None` records that no context was given, which is also
  /// published as the empty context. The adapter owns a copy, so a later change
  /// does not reach an event that was already published.
  pub fn set_mdc(&mut self, mdc: Option<&Mdc>) {
    self.mdc = mdc.cloned().unwrap_or_default();
    self.share_mdc();
  }

  /// Clears the diagnostic context so the next event carries none.
  ///
  /// Mirrors `DiagnosticLoggingAdapter.clearMDC`, whose implementation resets
  /// the context to an empty map: later events carry the empty context, the same
  /// context an absent one publishes.
  pub fn clear_mdc(&mut self) {
    self.mdc = empty_mdc();
    self.share_mdc();
  }

  fn share_mdc(&self) {
    if let Some(actor_mdc) = &self.actor_mdc {
      let current = self.mdc.clone();
      let replaced = actor_mdc
        .try_with(|shared| mem::replace(shared, current))
        .unwrap_or_else(|| panic!("already borrowed: re-entrant or concurrent use"));
      drop(replaced);
    }
  }

  /// Publishes an event at `level` whose message formats `template` with `args`.
  ///
  /// The message is filled left to right, one argument per `{}` placeholder,
  /// and the argument text is never scanned again, mirroring Pekko's
  /// `formatImpl`. Fewer arguments than placeholders leave the unmatched `{}`
  /// as written. More arguments append ` WARNING arguments left: <n>` after the
  /// formatted text, where `<n>` is the number of arguments that were not
  /// consumed.
  ///
  /// Like Pekko's `LoggingAdapter`, it publishes nothing, and formats nothing,
  /// when the filter turns `level` down for this source.
  pub fn log<A: fmt::Display>(&self, level: LogLevel, template: &str, args: &[A]) {
    if !self.is_enabled(level) {
      return;
    }
    let message = format_template(template, args);
    self.dispatch_event(level, &message, None, None, self.mdc.clone());
  }

  /// Publishes a pre-formatted event at `level` carrying an optional `cause`
  /// and `marker`, consulting the logging filter once and invoking `mdc` only
  /// when enabled.
  ///
  /// When `mdc` returns `None`, this publisher's own diagnostic context is
  /// used. Causes are attached to `Error` and `Warning` events; `Info` and
  /// `Debug` drop `cause`, matching Pekko's `Logging`.
  pub fn publish_event(
    &self,
    level: LogLevel,
    message: &str,
    cause: Option<&FailureCause>,
    marker: Option<LogMarker>,
    mdc: impl FnOnce() -> Option<Mdc>,
  ) {
    if !self.is_enabled_with_marker(level, marker.as_ref()) {
      return;
    }
    let resolved_mdc = mdc().unwrap_or_else(|| self.mdc.clone());
    self.dispatch_event(level, message, cause, marker, resolved_mdc);
  }

  /// Publishes a custom event on the underlying event stream while the stream
  /// remains alive.
  pub fn publish_custom<E: Any + Send + Sync>(&self, event: E) {
    self.bus.publish(event);
  }

  /// Publishes a warning event that carries `marker` and formats `template` with `args`.
  ///
  /// Mirrors `MarkerLoggingAdapter.warning(marker, template, args)`.
  pub(crate) fn warning_with_marker<A: fmt::Display>(&self, marker: LogMarker, template: &str, args: &[A]) {
    if self.is_enabled_with_marker(LogLevel::Warning, Some(&marker)) {
      let message = format_template(template, args);
      self.dispatch_event(LogLevel::Warning, &message, None, Some(marker), self.mdc.clone());
    }
  }

  /// Publishes an error event that carries `cause` itself and formats
  /// `template` with `args`.
  ///
  /// Mirrors `DiagnosticLoggingAdapter.error(cause, template, args)`. The
  /// delivered error keeps the same shared cause, so a subscriber recovers it
  /// through [`Error::cause`] and compares it with the sent one by identity,
  /// which is the original's `assertSame`. The cause's `Debug` text still stands
  /// in for the cause name a filter compares, and its `Display` text for the
  /// cause message, as the existing constructors do.
  pub fn error<C, A>(&self, cause: Arc<C>, template: &str, args: &[A])
  where
    C: fmt::Debug + fmt::Display + Send + Sync + 'static,
    A: fmt::Display,
  {
    self.publish_error(cause, template, args, |event| event);
  }

  /// Publishes what [`error`](Self::error) does for a `cause` that is logged without a
  /// stack trace.
  ///
  /// `Logging.stackTraceFor` asks the class of the cause (`Logging.scala:1167`), which
  /// [`error`](Self::error) cannot do for a type of another crate.
  pub fn error_no_stack_trace<C, A>(&self, cause: Arc<C>, template: &str, args: &[A])
  where
    C: NoStackTrace + fmt::Debug + fmt::Display + Send + Sync + 'static,
    A: fmt::Display,
  {
    self.publish_error(cause, template, args, Error::without_stack_trace);
  }

  fn publish_error<C, A>(&self, cause: Arc<C>, template: &str, args: &[A], finish: fn(Error) -> Error)
  where
    C: fmt::Debug + fmt::Display + Send + Sync + 'static,
    A: fmt::Display,
  {
    with_quiet_drop(cause, |cause| {
      if !self.is_error_enabled() {
        return;
      }
      let message = format_template(template, args);
      let mdc = self.mdc.clone();
      let mut event =
        Error::with_shared_cause(Arc::clone(cause), self.log_source.clone(), self.log_class.value(), &message)
          .with_diagnostics(mdc, self.actor_log_class);
      if let Some(name) = &self.logger_name {
        event = event.with_logger_name(name.clone());
      }
      self.publish(finish(event));
    });
  }

  /// Publishes an error event for a failure caught by a [`FailureCatcher`](fraktor_actor_port::supervision::FailureCatcher).
  pub(crate) fn error_with_failure(
    &self,
    cause_type: &'static str,
    cause_message: Option<String>,
    payload: Option<Box<dyn Any + Send>>,
    message: &str,
  ) {
    with_quiet_drop(payload.map(ErrorCause::from_payload), |cause| {
      self.error_with_captured(cause_type, cause_message, cause.as_ref(), message);
    });
  }

  /// As [`error_with_failure`](Self::error_with_failure), for a caller that keeps the failure.
  pub(crate) fn error_with_captured(
    &self,
    cause_type: &'static str,
    cause_message: Option<String>,
    cause: Option<&ErrorCause>,
    message: &str,
  ) {
    if !self.is_error_enabled() {
      return;
    }
    let mut event = Error::with_cause_and_message(
      cause_type.to_string(),
      cause_message,
      self.log_source.clone(),
      self.log_class.value(),
      Some(message),
    )
    .with_diagnostics(self.mdc.clone(), self.actor_log_class);
    if let Some(cause) = cause {
      event = event.with_captured_cause(cause.clone());
    }
    if let Some(name) = &self.logger_name {
      event = event.with_logger_name(name.clone());
    }
    self.publish(event);
  }

  /// Publishes a warning event with the metadata of `cause` whose message
  /// formats `template` with `args`.
  ///
  /// Mirrors `DiagnosticLoggingAdapter.warning(cause, template, args)`. The
  /// `Debug` text of the cause is its name, its `Display` text is its message,
  /// and its type is kept for a filter, as [`Self::error`] does.
  pub fn warning_with_cause<C, A>(&self, cause: C, template: &str, args: &[A])
  where
    C: fmt::Debug + fmt::Display + 'static,
    A: fmt::Display,
  {
    self.publish_warning(cause, template, args, |event| event);
  }

  /// Publishes what [`warning_with_cause`](Self::warning_with_cause) does for a `cause`
  /// that is logged without a stack trace, as
  /// [`error_no_stack_trace`](Self::error_no_stack_trace) does.
  pub fn warning_no_stack_trace<C, A>(&self, cause: C, template: &str, args: &[A])
  where
    C: NoStackTrace + fmt::Debug + fmt::Display + 'static,
    A: fmt::Display,
  {
    self.publish_warning(cause, template, args, Warning::without_stack_trace);
  }

  fn publish_warning<C, A>(&self, cause: C, template: &str, args: &[A], finish: fn(Warning) -> Warning)
  where
    C: fmt::Debug + fmt::Display + 'static,
    A: fmt::Display,
  {
    with_quiet_drop(cause, |cause| {
      if !self.is_warning_enabled() {
        return;
      }
      let message = format_template(template, args);
      let cause_message = cause.to_string();
      let mut event =
        Warning::with_borrowed_cause(cause, self.log_source.clone(), self.log_class.value(), &message, empty_mdc())
          .with_cause_message(cause_message)
          .with_diagnostics(self.mdc.clone(), self.actor_log_class);
      if let Some(name) = &self.logger_name {
        event = event.with_logger_name(name.clone());
      }
      self.publish(finish(event));
    });
  }

  /// Whether an event of `level` from this publisher is published.
  ///
  /// Mirrors `LoggingAdapter.isEnabled(level)`, which answers `false` for
  /// `OffLevel`, the level no event has.
  pub fn is_enabled(&self, level: LogLevel) -> bool {
    match level {
      | LogLevel::Off => false,
      | LogLevel::Error => self.is_error_enabled(),
      | LogLevel::Warning => self.is_warning_enabled(),
      | LogLevel::Info => self.is_info_enabled(),
      | LogLevel::Debug => self.is_debug_enabled(),
    }
  }

  /// Whether an event of `level` with an optional `marker` from this publisher
  /// is published.
  ///
  /// Mirrors `LoggingFilterWithMarker` checks in Pekko's `MarkerLoggingAdapter`.
  #[must_use]
  pub fn is_enabled_with_marker(&self, level: LogLevel, marker: Option<&LogMarker>) -> bool {
    let Some(marker) = marker else {
      return self.is_enabled(level);
    };
    match level {
      | LogLevel::Off => false,
      | LogLevel::Error => self
        .filter
        .as_ref()
        .is_none_or(|f| f.is_error_enabled_with_marker(self.actor_log_class, &self.log_source, marker)),
      | LogLevel::Warning => self
        .filter
        .as_ref()
        .is_none_or(|f| f.is_warning_enabled_with_marker(self.actor_log_class, &self.log_source, marker)),
      | LogLevel::Info => self
        .filter
        .as_ref()
        .is_none_or(|f| f.is_info_enabled_with_marker(self.actor_log_class, &self.log_source, marker)),
      | LogLevel::Debug => self
        .filter
        .as_ref()
        .is_none_or(|f| f.is_debug_enabled_with_marker(self.actor_log_class, &self.log_source, marker)),
    }
  }

  fn dispatch_event(
    &self,
    level: LogLevel,
    message: &str,
    cause: Option<&FailureCause>,
    marker: Option<LogMarker>,
    mdc: Mdc,
  ) {
    match level {
      | LogLevel::Off => {},
      | LogLevel::Error => self.dispatch_error(message, cause, marker, mdc),
      | LogLevel::Warning => self.dispatch_warning(message, cause, marker, mdc),
      | LogLevel::Info => self.dispatch_info(message, marker, mdc),
      | LogLevel::Debug => self.dispatch_debug(message, marker, mdc),
    }
  }

  fn dispatch_error(&self, message: &str, cause: Option<&FailureCause>, marker: Option<LogMarker>, mdc: Mdc) {
    let mut event = match cause {
      | Some(cause) => Error::with_failure_cause(cause, self.log_source.clone(), self.log_class.value(), message),
      | None => Error::new(self.log_source.clone(), self.log_class.value(), message),
    }
    .with_diagnostics(mdc, self.actor_log_class);
    if let Some(marker) = marker {
      event = event.with_marker(marker);
    }
    if let Some(name) = &self.logger_name {
      event = event.with_logger_name(name.clone());
    }
    self.publish(event);
  }

  fn dispatch_warning(&self, message: &str, cause: Option<&FailureCause>, marker: Option<LogMarker>, mdc: Mdc) {
    let mut event = match cause {
      | Some(cause) => Warning::with_failure_cause(cause, self.log_source.clone(), self.log_class.value(), message),
      | None => Warning::new(self.log_source.clone(), self.log_class.value(), message),
    }
    .with_diagnostics(mdc, self.actor_log_class);
    if let Some(marker) = marker {
      event = event.with_marker(marker);
    }
    if let Some(name) = &self.logger_name {
      event = event.with_logger_name(name.clone());
    }
    self.publish(event);
  }

  fn dispatch_info(&self, message: &str, marker: Option<LogMarker>, mdc: Mdc) {
    let mut event =
      Info::new(self.log_source.clone(), self.log_class.value(), message).with_diagnostics(mdc, self.actor_log_class);
    if let Some(marker) = marker {
      event = event.with_marker(marker);
    }
    if let Some(name) = &self.logger_name {
      event = event.with_logger_name(name.clone());
    }
    self.publish(event);
  }

  fn dispatch_debug(&self, message: &str, marker: Option<LogMarker>, mdc: Mdc) {
    let mut event =
      Debug::new(self.log_source.clone(), self.log_class.value(), message).with_diagnostics(mdc, self.actor_log_class);
    if let Some(marker) = marker {
      event = event.with_marker(marker);
    }
    if let Some(name) = &self.logger_name {
      event = event.with_logger_name(name.clone());
    }
    self.publish(event);
  }

  /// Mirrors `LoggingAdapter.isErrorEnabled`.
  pub fn is_error_enabled(&self) -> bool {
    self.filter.as_ref().is_none_or(|filter| filter.is_error_enabled(self.actor_log_class, &self.log_source))
  }

  /// Mirrors `LoggingAdapter.isWarningEnabled`.
  pub fn is_warning_enabled(&self) -> bool {
    self.filter.as_ref().is_none_or(|filter| filter.is_warning_enabled(self.actor_log_class, &self.log_source))
  }

  /// Mirrors `LoggingAdapter.isInfoEnabled`.
  pub fn is_info_enabled(&self) -> bool {
    self.filter.as_ref().is_none_or(|filter| filter.is_info_enabled(self.actor_log_class, &self.log_source))
  }

  /// Mirrors `LoggingAdapter.isDebugEnabled`.
  pub fn is_debug_enabled(&self) -> bool {
    self.filter.as_ref().is_none_or(|filter| filter.is_debug_enabled(self.actor_log_class, &self.log_source))
  }

  fn publish<E: LogEvent + Send + Sync + 'static>(&self, event: E) {
    self.bus.publish(event);
  }
}

/// Formats `template` with `args`, mirroring `formatImpl` in Pekko's
/// `Logging.scala`.
///
/// Every `{}` is replaced left to right with the display text of the next
/// argument; the replacement text is appended as written and never scanned for
/// further placeholders. A missing argument leaves its `{}` unchanged. Any
/// argument beyond the placeholders is reported as
/// ` WARNING arguments left: <n>`, where `<n>` is how many were not consumed.
pub(crate) fn format_template<A: fmt::Display>(template: &str, args: &[A]) -> String {
  let mut rendered = String::new();
  let mut next = 0;
  let mut rest = template;
  while let Some(open) = rest.find("{}") {
    rendered.push_str(&rest[..open]);
    match args.get(next) {
      | Some(argument) => {
        rendered.push_str(&format!("{}", argument));
        next += 1;
      },
      | None => rendered.push_str("{}"),
    }
    rest = &rest[open + 2..];
  }
  rendered.push_str(rest);
  let left = args.len().saturating_sub(next);
  if left > 0 {
    rendered.push_str(&format!(" WARNING arguments left: {}", left));
  }
  rendered
}
