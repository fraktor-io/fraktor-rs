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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What the scheduler reports to the log for [`SharedTables`].

use alloc::{
  format,
  string::{String, ToString},
};

use super::super::{
  dispatcher_execution_context::DISPATCHER_LOG_SOURCE,
  executor_value::{FailurePayload, SharedTables, ACTOR_LOG_CLASS},
};
use crate::kernel::actor::{
  logging::{Error, Info},
  scheduler::SchedulerLogEvent,
  supervision::ErrorCause,
};

impl SharedTables {
  /// Publishes the failure of a task the scheduler ran while it closed to
  /// the system's log, with the panic as its cause, as Pekko's
  /// `LightArrayRevolverScheduler.close` logs
  /// `log.error(e, "exception while executing timer task")`
  /// (`LightArrayRevolverScheduler.scala:190-197`).
  /// Publishes what the scheduler reports, as Pekko's
  /// `LightArrayRevolverScheduler` writes it to the system's log, and as the
  /// default dispatcher's `reportFailure` publishes the `TimeoutException`
  /// its `close` throws (`AbstractDispatcher.scala:220-224`).
  pub(in super::super) fn publish_scheduler_event(&self, event: SchedulerLogEvent) {
    match event {
      | SchedulerLogEvent::TaskFailed { message, cause_type, payload } => {
        self.publish_timer_failure("exception while executing timer task", message, cause_type, payload);
      },
      | SchedulerLogEvent::DriverFailed { message, cause_type, payload } => {
        self.publish_timer_failure("exception on LARS’ timer thread", message, cause_type, payload);
      },
      | SchedulerLogEvent::DriverGoesOn => {
        let info = Info::new(self.root_guardian.path().to_string(), ACTOR_LOG_CLASS, "starting new LARS thread");
        self.publish_scheduler_info(info);
      },
      | SchedulerLogEvent::DriverRestartFailed { message, cause_type, payload } => {
        self.publish_timer_failure("LARS cannot start new thread, ship’s going down!", message, cause_type, payload);
      },
      | SchedulerLogEvent::CloseTimedOut { timeout } => {
        let millis = timeout.as_millis();
        let unit = if millis == 1 { "millisecond" } else { "milliseconds" };
        let text = format!("Future timed out after [{millis} {unit}]");
        let error = Error::with_cause_and_message(
          String::from("java.util.concurrent.TimeoutException"),
          Some(text.clone()),
          String::from(DISPATCHER_LOG_SOURCE),
          ACTOR_LOG_CLASS,
          Some(&text),
        );
        self.report_dispatch_failure(error);
      },
    }
  }

  fn publish_scheduler_info(&self, info: Info) {
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      stream.publish(info.clone());
    }
    let sink = self.event_sink.with(|sink| sink.clone());
    if let Some(sink) = sink {
      sink.publish(&info);
    }
  }

  fn publish_timer_failure(
    &self,
    text: &str,
    message: Option<String>,
    cause_type: &'static str,
    payload: FailurePayload,
  ) {
    let source = self.root_guardian.path().to_string();
    let mut error = match message {
      | Some(message) => {
        Error::with_cause_and_message(cause_type.to_string(), Some(message), source, ACTOR_LOG_CLASS, Some(text))
      },
      | None => Error::with_cause_name(cause_type, source, ACTOR_LOG_CLASS, text),
    };
    if let Some(payload) = payload {
      error = error.with_captured_cause(ErrorCause::from_payload(payload));
    }
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      stream.publish(error.clone());
    }
    let sink = self.event_sink.with(|sink| sink.clone());
    if let Some(sink) = sink {
      sink.publish(&error);
    }
  }
}
