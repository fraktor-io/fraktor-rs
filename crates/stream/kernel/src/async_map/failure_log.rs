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

//! The log of a failure the supervision resumed (`logSupervisionFailure`, `Ops.scala:1371-1391`).

use alloc::string::ToString;

use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogLevel, LogPublisher};

use crate::kernel::{
  attributes::LogLevelsAttribute, error::StreamError, stage::CreateContext, stage_actor::StreamSupervisor, sync::Arc,
};

/// Logs, at the stage's `onFailure` level, each failure that the decider resumed.
///
/// Pekko logs through the stage's `log` (`StageLogging`), at the `onFailure` level of the
/// `LogLevels` attribute or `pekko.stream.materializer.stage-errors-default-log-level`
/// (`error`). Without a logger, the stage logs nothing.
#[derive(Clone)]
pub(crate) struct FailureLog {
  log: Option<LogPublisher>,
  level: Option<LogLevel>,
  stage: &'static str,
}

impl FailureLog {
  pub(crate) const fn new(stage: &'static str) -> Self {
    Self { log: None, level: None, stage }
  }

  pub(crate) fn set_logger(&mut self, log: LogPublisher) {
    self.log = Some(log);
  }

  pub(crate) fn set_level(&mut self, level: LogLevel) {
    self.level = Some(level);
  }

  /// Resolves the logger and effective `onFailure` log level from `cx`:
  /// explicit stage builder level -> inherited `LogLevels` attribute -> system
  /// `pekko.stream.materializer.stage-errors-default-log-level` -> `LogLevel::Error`.
  pub(crate) fn resolve(&self, cx: &CreateContext<'_>) -> Self {
    let level = self
      .level
      .or_else(|| cx.inherited().get::<LogLevelsAttribute>().map(LogLevelsAttribute::on_failure))
      .or_else(|| cx.env().supervisor().map(StreamSupervisor::stage_errors_default_log_level))
      .unwrap_or(LogLevel::Error);
    let log = self.log.clone().or_else(|| {
      cx.env().supervisor().map(|supervisor| LogPublisher::new(supervisor.event_stream(), self.stage, LogClass::new(0)))
    });
    Self { log, level: Some(level), stage: self.stage }
  }

  /// Logs that the supervision resumed after `error`.
  pub(crate) fn resumed(&self, error: &StreamError) {
    let Some(log) = &self.log else {
      return;
    };
    let level = self.level.unwrap_or(LogLevel::Error);
    // As `LoggingAdapter`, the error is formatted only for a level that is logged.
    if level == LogLevel::Off || !log.is_enabled(level) {
      return;
    }
    let message = error.to_string();
    match level {
      | LogLevel::Off => {},
      | LogLevel::Error => log.error(
        Arc::new(error.clone()),
        "Supervision strategy resumed after exception in {}: {}",
        &[self.stage, message.as_str()],
      ),
      | LogLevel::Warning => log.warning_with_cause(
        Arc::new(error.clone()),
        "Supervision strategy resumed after exception in {}: {}",
        &[self.stage, message.as_str()],
      ),
      // Pekko names the exception's class here; a stage failure is a `StreamError`.
      | level @ (LogLevel::Info | LogLevel::Debug) => log.log(
        level,
        "Supervision strategy resumed after exception in {}: {}: {}",
        &[self.stage, "StreamError", message.as_str()],
      ),
    }
  }
}
