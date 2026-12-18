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

//! System-level [`ActorLogger`] backed by the kernel [`EventStream`].

use alloc::{
  borrow::ToOwned,
  format,
  string::{String, ToString},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem as ClassicActorSystem,
    address::AddressDisplay,
    logging::{Debug, Error, Info, LogMarker, Mdc, MdcValue, Warning},
    supervision::FailureCause,
  },
  event::EventStream,
};

use crate::logging::{ActorLogger, LogLevel, TraceLogEvent};

const SYSTEM_LOG_CLASS: i32 = 3;
const PEKKO_SOURCE_KEY: &str = "pekkoSource";
const SOURCE_ACTOR_SYSTEM_KEY: &str = "sourceActorSystem";
const PEKKO_ADDRESS_KEY: &str = "pekkoAddress";
const DEFAULT_SYSTEM_LOGGER_NAME: &str = "org.apache.pekko.actor.typed.ActorSystem";

/// Thread-safe [`ActorLogger`] returned by
/// [`ActorSystem::log`](crate::actor_system::ActorSystem::log).
///
/// Mirrors `ActorSystemAdapter.log`: publishes log events to the system's
/// kernel [`EventStream`] after consulting its `LoggingFilter`.
pub(crate) struct SystemActorLogger {
  event_stream: EventStream,
  log_source: String,
  system_name: String,
  address: String,
  logger_name: String,
}

impl SystemActorLogger {
  /// Builds a system-level logger bound to `classic`.
  pub(crate) fn from_classic(classic: &ClassicActorSystem) -> Self {
    let dead = classic.dead_letters();
    let path = dead.path();
    let address = AddressDisplay::new(path.root().address()).to_string();
    let system_name = classic.name().to_owned();
    let log_source = format!("ActorSystem({system_name})");
    Self {
      event_stream: classic.event_stream(),
      log_source,
      system_name,
      address,
      logger_name: DEFAULT_SYSTEM_LOGGER_NAME.to_owned(),
    }
  }

  fn base_mdc(&self) -> Mdc {
    let mut mdc = Mdc::new();
    mdc.insert(PEKKO_SOURCE_KEY.to_owned(), MdcValue::from(self.log_source.clone()));
    mdc.insert(SOURCE_ACTOR_SYSTEM_KEY.to_owned(), MdcValue::from(self.system_name.clone()));
    mdc.insert(PEKKO_ADDRESS_KEY.to_owned(), MdcValue::from(self.address.clone()));
    mdc
  }

  fn is_enabled_with_marker(&self, level: LogLevel, marker: Option<&LogMarker>) -> bool {
    let filter = self.event_stream.logging_filter();
    match (level, marker) {
      | (LogLevel::Error, Some(m)) => filter.is_error_enabled_with_marker(None, &self.log_source, m),
      | (LogLevel::Error, None) => filter.is_error_enabled(None, &self.log_source),
      | (LogLevel::Warn, Some(m)) => filter.is_warning_enabled_with_marker(None, &self.log_source, m),
      | (LogLevel::Warn, None) => filter.is_warning_enabled(None, &self.log_source),
      | (LogLevel::Info, Some(m)) => filter.is_info_enabled_with_marker(None, &self.log_source, m),
      | (LogLevel::Info, None) => filter.is_info_enabled(None, &self.log_source),
      | (LogLevel::Debug | LogLevel::Trace, Some(m)) => filter.is_debug_enabled_with_marker(None, &self.log_source, m),
      | (LogLevel::Debug | LogLevel::Trace, None) => filter.is_debug_enabled(None, &self.log_source),
    }
  }
}

impl ActorLogger for SystemActorLogger {
  fn log(&self, level: LogLevel, message: &str, cause: Option<FailureCause>, marker: Option<&str>) {
    let log_marker = marker.map(LogMarker::new);
    if !self.is_enabled_with_marker(level, log_marker.as_ref()) {
      return;
    }
    match level {
      | LogLevel::Error => {
        let mut event = match cause {
          | Some(cause) => Error::with_failure_cause(&cause, self.log_source.clone(), SYSTEM_LOG_CLASS, message),
          | None => Error::new(self.log_source.clone(), SYSTEM_LOG_CLASS, message),
        }
        .with_diagnostics(self.base_mdc(), None)
        .with_logger_name(self.logger_name.clone());
        if let Some(m) = log_marker {
          event = event.with_marker(m);
        }
        self.event_stream.publish(event);
      },
      | LogLevel::Warn => {
        let mut event = match cause {
          | Some(cause) => Warning::with_failure_cause(&cause, self.log_source.clone(), SYSTEM_LOG_CLASS, message),
          | None => Warning::new(self.log_source.clone(), SYSTEM_LOG_CLASS, message),
        }
        .with_diagnostics(self.base_mdc(), None)
        .with_logger_name(self.logger_name.clone());
        if let Some(m) = log_marker {
          event = event.with_marker(m);
        }
        self.event_stream.publish(event);
      },
      | LogLevel::Info => {
        let mut event = Info::new(self.log_source.clone(), SYSTEM_LOG_CLASS, message)
          .with_diagnostics(self.base_mdc(), None)
          .with_logger_name(self.logger_name.clone());
        if let Some(m) = log_marker {
          event = event.with_marker(m);
        }
        self.event_stream.publish(event);
      },
      | LogLevel::Debug => {
        let mut event = Debug::new(self.log_source.clone(), SYSTEM_LOG_CLASS, message)
          .with_diagnostics(self.base_mdc(), None)
          .with_logger_name(self.logger_name.clone());
        if let Some(m) = log_marker {
          event = event.with_marker(m);
        }
        self.event_stream.publish(event);
      },
      | LogLevel::Trace => {
        let mut event = match cause {
          | Some(cause) => TraceLogEvent::with_failure_cause(&cause, self.log_source.clone(), message),
          | None => TraceLogEvent::new(self.log_source.clone(), message),
        }
        .with_diagnostics(self.base_mdc(), None)
        .with_logger_name(self.logger_name.clone());
        if let Some(m) = log_marker {
          event = event.with_marker(m);
        }
        self.event_stream.publish(event);
      },
    }
  }

  fn is_enabled(&self, level: LogLevel) -> bool {
    self.is_enabled_with_marker(level, None)
  }
}
