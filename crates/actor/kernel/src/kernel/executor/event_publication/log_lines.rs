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

//! The log lines that the parts of the system write through a log of their own.
//!
//! Pekko gives a log two ways to decide. `Logging(system, source)` asks the filter of the user for each line
//! (`event/Logging.scala:583-585`), and `Logging(bus, source)` asks the level of the event stream
//! (`event/Logging.scala:627-629, 1758-1759`). What the cells and the dispatchers publish straight to the event
//! stream asks neither, and is not here.

use alloc::{
  format,
  string::{String, ToString},
};

use super::super::executor_value::{SharedTables, ACTOR_LOG_CLASS};
#[cfg(feature = "test-support")]
use crate::kernel::actor::actor_system::configuration::system_log_source;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{empty_mdc, filter::LoggingFilter, ActorLogClass, Debug, Error, Info, LogLevel, Warning},
  },
  sync::Arc,
};

impl SharedTables {
  /// Returns the filter that the logs of the system ask, also after the
  /// default loggers have stopped.
  pub(crate) const fn logging_filter(&self) -> &Arc<dyn LoggingFilter> {
    &self.logging_filter
  }

  /// Writes a line of the log of the actor `source`, which
  /// `Logging(context.system, this)` makes (`actor/Actor.scala:348`).
  ///
  /// The source of the line is the path of the actor with the default address of
  /// the provider (`LogSource.fromActorRef`, `event/Logging.scala:339-347`).
  pub(crate) fn log_of_actor(&self, source: &ActorRef, level: LogLevel, line: impl FnOnce() -> String) {
    let path = source.path();
    let address = self.provider.default_address();
    let log_source = address.map_or_else(|| path.to_string(), |address| path.to_string_with_address(address));
    self.log_of_system(log_source, self.actor_log_class(source), level, line);
  }

  /// Writes an error of the system's own log (`ActorSystem.log`,
  /// `actor/ActorSystem.scala:991-994`), as the creation of a test actor does.
  #[cfg(feature = "test-support")]
  pub(in super::super) fn log_error_of_system(&self, line: impl FnOnce() -> String) {
    let log_source = system_log_source(self.root.root().address().system());
    self.log_of_system(log_source, None, LogLevel::Error, line);
  }

  /// Writes a line of the log of the timers of an actor, which
  /// `Logging(ctx.system, classOf[TimerScheduler])` makes
  /// (`actor/dungeon/TimerSchedulerImpl.scala:62`).
  pub(crate) fn log_of_timers(&self, level: LogLevel, line: impl FnOnce() -> String) {
    self.log_of_part("TimerScheduler", level, line);
  }

  /// Writes a line of the log that `Logging(system, classOf[part])` makes, where `part` is a class
  /// of the system that is no actor (`event/Logging.scala:361-364, 583-585`).
  pub(crate) fn log_of_part(&self, part: &str, level: LogLevel, line: impl FnOnce() -> String) {
    self.log_of_system(self.log_source_of(part), None, level, line);
  }

  /// Returns the source of the lines of `part`, a class of the system that is
  /// no actor (`LogSource.fromClass`, `event/Logging.scala:361-364`).
  pub(crate) fn log_source_of(&self, part: &str) -> String {
    let address = self.root.root().address();
    format!("{part}({}://{})", address.protocol(), address.system())
  }

  /// Asks the filter of the user once, and builds `line` only when it is
  /// published. A failure of a subscriber reaches the caller, as it does from
  /// `BusLogging` (`event/Logging.scala:2027-2060`).
  fn log_of_system(
    &self,
    source: String,
    log_class: Option<ActorLogClass>,
    level: LogLevel,
    line: impl FnOnce() -> String,
  ) {
    let filter = self.logging_filter();
    let is_enabled = match level {
      | LogLevel::Off => false,
      | LogLevel::Error => filter.is_error_enabled(log_class, &source),
      | LogLevel::Warning => filter.is_warning_enabled(log_class, &source),
      | LogLevel::Info => filter.is_info_enabled(log_class, &source),
      | LogLevel::Debug => filter.is_debug_enabled(log_class, &source),
    };
    if !is_enabled {
      return;
    }
    let text = line();
    match level {
      | LogLevel::Off => {},
      | LogLevel::Error => {
        self.publish_straight(Error::new(source, ACTOR_LOG_CLASS, &text).with_diagnostics(empty_mdc(), log_class));
      },
      | LogLevel::Warning => {
        self.publish_straight(Warning::new(source, ACTOR_LOG_CLASS, &text).with_diagnostics(empty_mdc(), log_class));
      },
      | LogLevel::Info => {
        self.publish_straight(Info::new(source, ACTOR_LOG_CLASS, &text).with_diagnostics(empty_mdc(), log_class));
      },
      | LogLevel::Debug => {
        self.publish_straight(Debug::new(source, ACTOR_LOG_CLASS, &text).with_diagnostics(empty_mdc(), log_class));
      },
    }
  }

  /// Publishes an error of the log of the provider, which
  /// `Logging.withMarker(eventStream, ..)` makes and which so asks the level of
  /// the event stream alone (`actor/ActorRefProvider.scala:411-412`).
  pub(crate) fn log_error_of_provider(&self, error: impl FnOnce() -> Error) {
    if self.stream_admits(LogLevel::Error) {
      self.publish_failure_event(error());
    }
  }
}
