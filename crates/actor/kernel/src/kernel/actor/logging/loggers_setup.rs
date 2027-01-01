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

//! The setup that configures `pekko.loggers` and `pekko.loggers-dispatcher`.

use alloc::{string::String, vec, vec::Vec};

use crate::kernel::{
  actor::{logging::LoggerSpec, setup::Setup},
  dispatch::DEFAULT_DISPATCHER_ID,
  drop_one_by_one::DropOneByOne,
};

#[cfg(test)]
#[path = "loggers_setup_test.rs"]
mod tests;

/// Configures the loggers that an actor system starts automatically on boot.
///
/// Mirrors `pekko.loggers` (`reference.conf:19`) and `pekko.loggers-dispatcher`
/// (`reference.conf:31`), read by `ActorSystem.Settings.Loggers` and
/// `Settings.LoggersDispatcher` (`ActorSystem.scala:435-436`). When omitted or
/// left with an empty logger list, the system starts [`DefaultLogger`], as
/// `LoggingBus.startDefaultLoggers` falls back to `DefaultLogger` on `Nil`
/// (`event/Logging.scala:130-133`).
///
/// [`DefaultLogger`]: crate::kernel::actor::logging::std_out::DefaultLogger
#[derive(Clone, Debug)]
pub struct LoggersSetup {
  loggers: DropOneByOne<Vec<LoggerSpec>>,
  loggers_dispatcher: String,
}

impl Setup for LoggersSetup {}

impl Default for LoggersSetup {
  fn default() -> Self {
    Self::defaults()
  }
}

impl LoggersSetup {
  /// Returns the Pekko `reference.conf` defaults:
  /// `pekko.loggers = ["org.apache.pekko.event.Logging$DefaultLogger"]` and
  /// `pekko.loggers-dispatcher = "pekko.actor.default-dispatcher"`.
  #[must_use]
  pub fn defaults() -> Self {
    let loggers = DropOneByOne(vec![LoggerSpec::default_logger()]);
    Self { loggers, loggers_dispatcher: String::from(DEFAULT_DISPATCHER_ID) }
  }

  /// Replaces the configured `pekko.loggers` list.
  ///
  /// An empty list falls back to `[LoggerSpec::default_logger()]` at system
  /// startup, matching `event/Logging.scala:130-133`.
  #[must_use]
  pub fn with_loggers(mut self, loggers: Vec<LoggerSpec>) -> Self {
    self.loggers = DropOneByOne(loggers);
    self
  }

  /// Sets `pekko.loggers-dispatcher`, the dispatcher id applied to each
  /// configured logger actor (`event/Logging.scala:223`).
  #[must_use]
  pub fn with_loggers_dispatcher(mut self, dispatcher: impl Into<String>) -> Self {
    self.loggers_dispatcher = dispatcher.into();
    self
  }

  /// Returns the configured `pekko.loggers` entries.
  #[must_use]
  pub fn loggers(&self) -> &[LoggerSpec] {
    &self.loggers
  }

  /// Returns `pekko.loggers-dispatcher`.
  #[must_use]
  pub fn loggers_dispatcher(&self) -> &str {
    &self.loggers_dispatcher
  }
}
