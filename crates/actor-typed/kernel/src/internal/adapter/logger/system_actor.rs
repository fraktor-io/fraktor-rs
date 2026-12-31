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

//! Thin system-level [`ActorLogger`] delegating to Classic [`LogPublisher`].

use alloc::{borrow::ToOwned, format, string::ToString};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem as ClassicActorSystem,
  address::AddressDisplay,
  logging::{LogClass, LogLevel as ClassicLogLevel, LogMarker, LogPublisher, Mdc, MdcValue},
  supervision::FailureCause,
};
use fraktor_actor_kernel::kernel::drop_one_by_one::{DropOneByOne, FailureChain};

use crate::logging::{ActorLogger, LogLevel, TraceLogEvent};

const PEKKO_SOURCE_KEY: &str = "pekkoSource";
const SOURCE_ACTOR_SYSTEM_KEY: &str = "sourceActorSystem";
const PEKKO_ADDRESS_KEY: &str = "pekkoAddress";
const DEFAULT_SYSTEM_LOGGER_NAME: &str = "org.apache.pekko.actor.typed.ActorSystem";

/// Thread-safe [`ActorLogger`] returned by
/// [`ActorSystem::log`](crate::actor_system::ActorSystem::log).
///
/// Mirrors `ActorSystemAdapter.log`: attaches system-level `ActorMdc` fields
/// and delegates classic 4-level log dispatch and filter checks directly to
/// Classic [`LogPublisher`].
pub(crate) struct SystemActorLogger {
  publisher: LogPublisher,
}

impl SystemActorLogger {
  /// Builds a system-level logger bound to `classic`.
  pub(crate) fn from_classic(classic: &ClassicActorSystem) -> Self {
    let dead = classic.dead_letters();
    let path = dead.path();
    let address = AddressDisplay::new(path.root().address()).to_string();
    let system_name = classic.name().to_owned();
    let log_source = format!("ActorSystem({system_name})");
    let event_stream = classic.event_stream();
    let mut mdc = Mdc::new();
    mdc.insert(PEKKO_SOURCE_KEY.to_owned(), MdcValue::from(log_source.clone()));
    mdc.insert(SOURCE_ACTOR_SYSTEM_KEY.to_owned(), MdcValue::from(system_name));
    mdc.insert(PEKKO_ADDRESS_KEY.to_owned(), MdcValue::from(address));
    let mut publisher =
      LogPublisher::with_filter(&event_stream, &log_source, LogClass::ACTOR, event_stream.logging_filter())
        .with_logger_name(DEFAULT_SYSTEM_LOGGER_NAME);
    publisher.set_mdc(Some(&mdc));
    Self { publisher }
  }
}

impl ActorLogger for SystemActorLogger {
  fn log(&self, level: LogLevel, message: &str, cause: Option<FailureCause>, marker: Option<&str>) {
    // The last clone may go here, and its drop must not meet a panic of the logger.
    let causes = DropOneByOne(FailureChain::new(cause));
    let cause = causes.outermost();
    let log_marker = marker.map(LogMarker::new);
    match level.to_classic() {
      | Some(classic_level) => {
        self.publisher.publish_event(classic_level, message, cause, log_marker, || None);
      },
      | None => {
        if !self.publisher.is_enabled_with_marker(ClassicLogLevel::Debug, log_marker.as_ref()) {
          return;
        }
        let mut event = match cause {
          | Some(cause) => TraceLogEvent::with_failure_cause(cause, self.publisher.log_source().to_owned(), message),
          | None => TraceLogEvent::new(self.publisher.log_source().to_owned(), message),
        }
        .with_diagnostics(self.publisher.mdc().clone(), None);
        if let Some(marker) = log_marker {
          event = event.with_marker(marker);
        }
        if let Some(name) = self.publisher.logger_name() {
          event = event.with_logger_name(name.to_owned());
        }
        self.publisher.publish_custom(event);
      },
    }
  }

  fn is_enabled(&self, level: LogLevel) -> bool {
    self.publisher.is_enabled(level.to_classic().unwrap_or(ClassicLogLevel::Debug))
  }
}
