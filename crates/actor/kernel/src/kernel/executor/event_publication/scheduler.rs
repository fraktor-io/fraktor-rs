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

use alloc::string::{String, ToString};

use fraktor_actor_port::scheduler::SchedulerCloseError;

use super::super::{
  dispatcher_execution_context::DISPATCHER_LOG_SOURCE,
  executor_value::{FailurePayload, SharedTables, ACTOR_LOG_CLASS},
};
use crate::kernel::{
  actor::{
    logging::{Error, Info, LogEvent},
    scheduler::SchedulerLogEvent,
    supervision::ErrorCause,
  },
  execution_host::with_quiet_drop,
};

impl SharedTables {
  /// Publishes what the scheduler reports.
  ///
  /// Pekko's `LightArrayRevolverScheduler` writes it to the system's log, whose
  /// `error` and `info` ask the logging filter of the system first
  /// (`LightArrayRevolverScheduler.scala:190-197, 307-323`,
  /// `ActorSystem.scala:987-996`, `Logging.scala:1238, 1400`). The
  /// `TimeoutException` that its `close` throws is no log line:
  /// [`publish_scheduler_close_error`](Self::publish_scheduler_close_error) has it.
  pub(in super::super) fn publish_scheduler_event(&self, event: SchedulerLogEvent) {
    match event {
      | SchedulerLogEvent::TaskFailed { message, cause_type, payload } => {
        self.publish_timer_failure("exception while executing timer task", message, cause_type, payload);
      },
      | SchedulerLogEvent::DriverFailed { message, cause_type, payload } => {
        self.publish_timer_failure("exception on LARS’ timer thread", message, cause_type, payload);
      },
      | SchedulerLogEvent::DriverGoesOn => {
        let source = self.root_guardian.path().to_string();
        if self.logging_filter.is_info_enabled(None, &source) {
          self.publish_scheduler_info(Info::new(source, ACTOR_LOG_CLASS, "starting new LARS thread"));
        }
      },
      | SchedulerLogEvent::DriverRestartFailed { message, cause_type, payload } => {
        self.publish_timer_failure("LARS cannot start new thread, ship’s going down!", message, cause_type, payload);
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

  /// Publishes that the scheduler of the system did not close cleanly, as the
  /// default dispatcher's `reportFailure` publishes the `TimeoutException` that
  /// `close` throws out of a termination callback (`ActorSystem.scala:1093, 1354`,
  /// `AbstractDispatcher.scala:220-224`). No logging filter is asked.
  pub(in super::super) fn publish_scheduler_close_error(&self, error: SchedulerCloseError) {
    let text = error.to_string();
    let event = Error::with_cause_and_message(
      String::from("java.util.concurrent.TimeoutException"),
      Some(text.clone()),
      String::from(DISPATCHER_LOG_SOURCE),
      ACTOR_LOG_CLASS,
      Some(&text),
    );
    self.report_dispatch_failure(event);
  }

  /// The filter is code of the user, as a subscriber is, so the failure is kept while it is asked.
  /// The drop of a failure that it refuses fails nobody either.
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
    with_quiet_drop(error, |error| {
      if self.logging_filter.is_error_enabled(None, error.log_source()) {
        self.publish_failure_event(error.clone());
      }
    });
  }
}
