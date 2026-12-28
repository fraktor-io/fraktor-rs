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

//! The setup that names the system's logging filter.

use alloc::boxed::Box;
use core::fmt;

use crate::kernel::actor::logging::filter::LoggingFilter;
use crate::kernel::actor::setup::Setup;
use crate::kernel::event::EventStream;
use crate::kernel::sync::Arc;

type Factory = dyn Fn(&EventStream) -> Arc<dyn LoggingFilter> + Send + Sync;

/// Names the filter the system's actor logs ask.
///
/// Mirrors the setting `pekko.logging-filter`, the class Pekko builds with the
/// system's settings and event stream and keeps as `ActorSystem.logFilter`.
/// The system builds the filter from its event stream when it starts. Without
/// this setup it uses a [`DefaultLoggingFilter`](crate::kernel::actor::logging::filter::DefaultLoggingFilter),
/// as Pekko's default setting does.
#[derive(Clone)]
pub struct LoggingFilterSetup {
  factory: Arc<Factory>,
}

impl LoggingFilterSetup {
  /// Creates a setup whose filter `factory` builds from the system's event
  /// stream.
  ///
  /// The system calls `factory` before it has a scheduler or an actor, as
  /// Pekko does (`ActorSystem.scala:987-998`), so `factory` can publish to the
  /// stream and subscribe to it, but not start the stream's unsubscriber.
  pub fn new<F>(factory: F) -> Self
  where
    F: Fn(&EventStream) -> Arc<dyn LoggingFilter> + Send + Sync + 'static,
  {
    Self { factory: Arc::from(Box::new(factory) as Box<Factory>) }
  }

  /// Builds the filter for `event_stream`.
  pub fn create(&self, event_stream: &EventStream) -> Arc<dyn LoggingFilter> {
    (self.factory)(event_stream)
  }
}

impl fmt::Debug for LoggingFilterSetup {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("LoggingFilterSetup").finish_non_exhaustive()
  }
}

impl Setup for LoggingFilterSetup {}
