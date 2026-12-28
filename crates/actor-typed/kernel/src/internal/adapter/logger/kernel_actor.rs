// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Logger that publishes typed actor log entries to the kernel `EventStream`.

use alloc::{
  borrow::ToOwned,
  collections::BTreeMap,
  string::{String, ToString},
  vec::Vec,
};
use core::cell::RefCell;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::WeakActorSystem,
    address::AddressDisplay,
    logging::{ActorLogClass, Debug, Error, Info, LogMarker, Mdc, MdcValue, Warning},
    supervision::{ActorError, FailureCause},
    ActorContext as ClassicActorContext,
  },
  event::EventStream,
};
use fraktor_actor_port::execution_host;

use crate::logging::{ActorLogger, LogLevel, TraceLogEvent};

const TYPED_ACTOR_LOG_CLASS: i32 = 3;
const PEKKO_SOURCE_KEY: &str = "pekkoSource";
const SOURCE_ACTOR_SYSTEM_KEY: &str = "sourceActorSystem";
const PEKKO_ADDRESS_KEY: &str = "pekkoAddress";
const PEKKO_TAGS_KEY: &str = "pekkoTags";
const SOURCE_THREAD_KEY: &str = "sourceThread";

/// Real-system [`ActorLogger`] backed by the kernel [`EventStream`].
///
/// Publishes `Error`, `Warning`, `Info`, `Debug`, and typed [`TraceLogEvent`]
/// events to the system's event stream after consulting its `LoggingFilter`,
/// carrying the actor path as `log_source` and `pekkoSource`,
/// `sourceActorSystem` and `pekkoAddress` in MDC, the actor's
/// [`ActorLogClass`], and any custom logger name set via
/// `ActorContext::set_logger_name`. Describes the panic payload of a failure
/// through the system, as the system describes the failures it logs.
pub(crate) struct KernelActorLogger {
  event_stream: Option<EventStream>,
  system: WeakActorSystem,
  actor_log_class: Option<ActorLogClass>,
  log_source: String,
  /// The entries that stay the same for the life of the actor. A clone shares
  /// their values.
  fixed_mdc: Mdc,
  logger_name: Option<String>,
  extra_mdc: RefCell<BTreeMap<String, String>>,
}

impl KernelActorLogger {
  /// Builds a logger bound to the classic context of a typed actor.
  pub(crate) fn from_classic(classic: &ClassicActorContext<'_>) -> Self {
    let self_ref = classic.self_ref();
    let path = self_ref.path();
    let address = path.root().address();
    let tags = classic.actor_tags().into_iter().collect::<Vec<_>>().join(",");
    let log_source = path.to_string();
    let mut fixed_mdc = Mdc::new();
    fixed_mdc.insert(PEKKO_SOURCE_KEY.to_owned(), MdcValue::from(log_source.clone()));
    fixed_mdc.insert(SOURCE_ACTOR_SYSTEM_KEY.to_owned(), MdcValue::from(address.system().to_owned()));
    fixed_mdc.insert(PEKKO_ADDRESS_KEY.to_owned(), MdcValue::from(AddressDisplay::new(address).to_string()));
    if !tags.is_empty() {
      fixed_mdc.insert(PEKKO_TAGS_KEY.to_owned(), MdcValue::from(tags));
    }
    Self {
      event_stream: classic.event_stream(),
      system: classic.system(),
      actor_log_class: classic.actor_log_class(),
      log_source,
      fixed_mdc,
      logger_name: None,
      extra_mdc: RefCell::new(BTreeMap::new()),
    }
  }

  /// Replaces the logger name reported on subsequent events from this actor.
  pub(crate) fn set_logger_name(&mut self, name: &str) {
    self.logger_name = Some(name.to_owned());
  }

  fn base_mdc(&self) -> Mdc {
    let mut mdc = self.fixed_mdc.clone();
    if let Some(thread_name) = execution_host().current_thread_name() {
      mdc.insert(SOURCE_THREAD_KEY.to_owned(), MdcValue::from(thread_name));
    }
    for (key, value) in self.extra_mdc.borrow().iter() {
      mdc.insert(key.clone(), MdcValue::from(value.clone()));
    }
    mdc
  }

  fn publish_error(&self, stream: &EventStream, message: &str, cause: Option<FailureCause>, marker: Option<LogMarker>) {
    let mut event = match cause {
      | Some(cause) => Error::with_failure_cause(&cause, self.log_source.clone(), TYPED_ACTOR_LOG_CLASS, message),
      | None => Error::new(self.log_source.clone(), TYPED_ACTOR_LOG_CLASS, message),
    }
    .with_diagnostics(self.base_mdc(), self.actor_log_class);
    if let Some(marker) = marker {
      event = event.with_marker(marker);
    }
    if let Some(name) = &self.logger_name {
      event = event.with_logger_name(name.clone());
    }
    stream.publish(event);
  }

  fn publish_warning(
    &self,
    stream: &EventStream,
    message: &str,
    cause: Option<FailureCause>,
    marker: Option<LogMarker>,
  ) {
    let mut event = match cause {
      | Some(cause) => Warning::with_failure_cause(&cause, self.log_source.clone(), TYPED_ACTOR_LOG_CLASS, message),
      | None => Warning::new(self.log_source.clone(), TYPED_ACTOR_LOG_CLASS, message),
    }
    .with_diagnostics(self.base_mdc(), self.actor_log_class);
    if let Some(marker) = marker {
      event = event.with_marker(marker);
    }
    if let Some(name) = &self.logger_name {
      event = event.with_logger_name(name.clone());
    }
    stream.publish(event);
  }

  fn publish_info(&self, stream: &EventStream, message: &str, marker: Option<LogMarker>) {
    let mut event = Info::new(self.log_source.clone(), TYPED_ACTOR_LOG_CLASS, message)
      .with_diagnostics(self.base_mdc(), self.actor_log_class);
    if let Some(marker) = marker {
      event = event.with_marker(marker);
    }
    if let Some(name) = &self.logger_name {
      event = event.with_logger_name(name.clone());
    }
    stream.publish(event);
  }

  fn publish_debug(&self, stream: &EventStream, message: &str, marker: Option<LogMarker>) {
    let mut event = Debug::new(self.log_source.clone(), TYPED_ACTOR_LOG_CLASS, message)
      .with_diagnostics(self.base_mdc(), self.actor_log_class);
    if let Some(marker) = marker {
      event = event.with_marker(marker);
    }
    if let Some(name) = &self.logger_name {
      event = event.with_logger_name(name.clone());
    }
    stream.publish(event);
  }

  fn publish_trace(&self, stream: &EventStream, message: &str, cause: Option<FailureCause>, marker: Option<LogMarker>) {
    let mut event = match cause {
      | Some(cause) => TraceLogEvent::with_failure_cause(&cause, self.log_source.clone(), message),
      | None => TraceLogEvent::new(self.log_source.clone(), message),
    }
    .with_diagnostics(self.base_mdc(), self.actor_log_class);
    if let Some(marker) = marker {
      event = event.with_marker(marker);
    }
    if let Some(name) = &self.logger_name {
      event = event.with_logger_name(name.clone());
    }
    stream.publish(event);
  }

  fn is_enabled_with_marker(&self, stream: &EventStream, level: LogLevel, marker: Option<&LogMarker>) -> bool {
    let filter = stream.logging_filter();
    match (level, marker) {
      | (LogLevel::Error, Some(m)) => filter.is_error_enabled_with_marker(self.actor_log_class, &self.log_source, m),
      | (LogLevel::Error, None) => filter.is_error_enabled(self.actor_log_class, &self.log_source),
      | (LogLevel::Warn, Some(m)) => filter.is_warning_enabled_with_marker(self.actor_log_class, &self.log_source, m),
      | (LogLevel::Warn, None) => filter.is_warning_enabled(self.actor_log_class, &self.log_source),
      | (LogLevel::Info, Some(m)) => filter.is_info_enabled_with_marker(self.actor_log_class, &self.log_source, m),
      | (LogLevel::Info, None) => filter.is_info_enabled(self.actor_log_class, &self.log_source),
      | (LogLevel::Debug | LogLevel::Trace, Some(m)) => {
        filter.is_debug_enabled_with_marker(self.actor_log_class, &self.log_source, m)
      },
      | (LogLevel::Debug | LogLevel::Trace, None) => filter.is_debug_enabled(self.actor_log_class, &self.log_source),
    }
  }
}

impl ActorLogger for KernelActorLogger {
  fn log(&self, level: LogLevel, message: &str, cause: Option<FailureCause>, marker: Option<&str>) {
    let Some(stream) = &self.event_stream else {
      return;
    };
    let log_marker = marker.map(LogMarker::new);
    if !self.is_enabled_with_marker(stream, level, log_marker.as_ref()) {
      return;
    }
    match level {
      | LogLevel::Error => self.publish_error(stream, message, cause, log_marker),
      | LogLevel::Warn => self.publish_warning(stream, message, cause, log_marker),
      | LogLevel::Info => self.publish_info(stream, message, log_marker),
      | LogLevel::Debug => self.publish_debug(stream, message, log_marker),
      | LogLevel::Trace => self.publish_trace(stream, message, cause, log_marker),
    }
  }

  fn describe_failure(&self, error: &ActorError) -> Option<ActorError> {
    self.system.describe_failure(error)
  }

  fn set_mdc(&self, mdc: &BTreeMap<String, String>) {
    // Mirrors `MDC.put` in `WithMdcBehaviorInterceptor.setMdcValues`: the
    // entries are added to the ones already set, and a repeated key takes the
    // new value.
    self.extra_mdc.borrow_mut().extend(mdc.iter().map(|(key, value)| (key.clone(), value.clone())));
  }

  fn clear_mdc(&self) {
    self.extra_mdc.borrow_mut().clear();
  }

  fn is_enabled(&self, level: LogLevel) -> bool {
    let Some(stream) = &self.event_stream else {
      return false;
    };
    self.is_enabled_with_marker(stream, level, None)
  }
}
