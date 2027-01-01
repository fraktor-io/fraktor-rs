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

//! What a restart operator logs (`logIt` and `loggingEnabled`, `RestartFlow.scala:168-173,221-250`).

use alloc::{format, string::String};

use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogLevel, LogPublisher};

use crate::kernel::{
  attributes::LogLevelsAttribute, error::StreamError, stage::CreateContext, stage_actor::StreamSupervisor,
};

/// The logger of a stage. A stage outside an actor system logs nothing.
pub(crate) struct BackoffLog {
  publisher: Option<LogPublisher>,
  /// The failures of the stage are logged, so its restarts are too.
  restarts: bool,
}

impl BackoffLog {
  pub(crate) fn of(class: &str, cx: &CreateContext<'_>) -> Self {
    let supervisor = cx.env().supervisor();
    let publisher = supervisor.map(|supervisor| {
      let source = format!("org.apache.pekko.stream.scaladsl.{class}({})", supervisor.actor_ref().path());
      LogPublisher::new(supervisor.event_stream(), &source, LogClass::new(0))
    });
    let on_failure = cx
      .inherited()
      .get::<LogLevelsAttribute>()
      .map(LogLevelsAttribute::on_failure)
      .or_else(|| supervisor.map(StreamSupervisor::stage_errors_default_log_level));
    Self { publisher, restarts: on_failure != Some(LogLevel::Off) }
  }

  /// Logs `message` at the debug level, and builds it only if that level is logged.
  pub(crate) fn debug(&self, message: impl FnOnce() -> String) {
    self.write(LogLevel::Debug, None, message);
  }

  /// Logs that the wrapped stream is restarted, because of `cause` if it has failed.
  pub(crate) fn restart(&self, level: LogLevel, cause: Option<&StreamError>, message: impl FnOnce() -> String) {
    if self.restarts {
      self.write(level, cause, message);
    }
  }

  fn write(&self, level: LogLevel, cause: Option<&StreamError>, message: impl FnOnce() -> String) {
    let Some(log) = self.publisher.as_ref().filter(|log| level != LogLevel::Off && log.is_enabled(level)) else {
      return;
    };
    let message = message();
    let args = [message.as_str()];
    match (level, cause) {
      // A warning leaves a `NoStackTrace` out (`RestartFlow.scala:241-244`).
      | (LogLevel::Warning, Some(cause)) if cause.is_no_stack_trace() => log.log(level, "{}", &args),
      | (_, Some(cause)) => cause.log_to(log, level, "{}", &args),
      | _ => log.log(level, "{}", &args),
    }
  }
}
