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

use fraktor_actor_kernel::kernel::actor::logging::{LogLevel, LogPublisher};

use crate::kernel::{error::StreamError, sync::Arc};

/// Logs, at the stage's `onFailure` level, each failure that the decider resumed.
///
/// Pekko logs through the stage's `log` (`StageLogging`), at the `onFailure` level of the
/// `LogLevels` attribute or `pekko.stream.materializer.stage-errors-default-log-level`
/// (`error`). Without a logger, the stage logs nothing.
#[derive(Clone)]
pub(crate) struct FailureLog {
  log: Option<LogPublisher>,
  level: LogLevel,
  stage: &'static str,
}

impl FailureLog {
  pub(crate) const fn new(stage: &'static str) -> Self {
    Self { log: None, level: LogLevel::Error, stage }
  }

  pub(crate) fn set_logger(&mut self, log: LogPublisher) {
    self.log = Some(log);
  }

  pub(crate) fn set_level(&mut self, level: LogLevel) {
    self.level = level;
  }

  /// Logs that the supervision resumed after `error`.
  pub(crate) fn resumed(&self, error: &StreamError) {
    let Some(log) = &self.log else {
      return;
    };
    // As `LoggingAdapter`, the error is formatted only for a level that is logged.
    if self.level == LogLevel::Off || !log.is_enabled(self.level) {
      return;
    }
    let message = error.to_string();
    match self.level {
      | LogLevel::Off => {},
      | LogLevel::Error => log.error(
        Arc::new(error.clone()),
        "Supervision strategy resumed after exception in {}: {}",
        &[self.stage, message.as_str()],
      ),
      | LogLevel::Warning => log.log(
        LogLevel::Warning,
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
