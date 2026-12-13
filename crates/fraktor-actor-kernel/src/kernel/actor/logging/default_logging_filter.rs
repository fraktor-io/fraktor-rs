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

//! The filter that follows the level of an event stream.

use alloc::boxed::Box;

use crate::kernel::actor::logging::actor_log_class::ActorLogClass;
use crate::kernel::actor::logging::log_level::LogLevel;
use crate::kernel::actor::logging::logging_filter::LoggingFilter;
use crate::kernel::event::EventStream;
use crate::kernel::sync::Arc;

type LevelSource = dyn Fn() -> Option<LogLevel> + Send + Sync;

/// Publishes the levels the event stream's loggers listen to.
///
/// Mirrors `org.apache.pekko.event.DefaultLoggingFilter`, which asks
/// `eventStream.logLevel` on every question, so a later
/// [`EventStream::set_log_level`] changes the answer. A system's stream gets
/// `pekko.loglevel` when the system starts. A stream made directly has no
/// level until one is set, which reads as Pekko's initial `OffLevel`: no
/// level is published then.
#[derive(Clone)]
pub struct DefaultLoggingFilter {
  level: Arc<LevelSource>,
}

impl DefaultLoggingFilter {
  /// Creates a filter that follows the level of `event_stream`.
  ///
  /// Mirrors `new DefaultLoggingFilter(settings, eventStream)`, which passes
  /// `() => eventStream.logLevel` to the primary constructor.
  pub fn new(event_stream: &EventStream) -> Self {
    Self { level: Arc::from(Box::new(event_stream.log_level_source()) as Box<LevelSource>) }
  }

  fn accepts(&self, level: LogLevel) -> bool {
    (self.level)().is_some_and(|current| level <= current)
  }
}

impl LoggingFilter for DefaultLoggingFilter {
  fn is_error_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    self.accepts(LogLevel::Error)
  }

  fn is_warning_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    self.accepts(LogLevel::Warning)
  }

  fn is_info_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    self.accepts(LogLevel::Info)
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    self.accepts(LogLevel::Debug)
  }
}
