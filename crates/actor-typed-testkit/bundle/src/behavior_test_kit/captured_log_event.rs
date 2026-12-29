// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A log event captured by `BehaviorTestKit`.

use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_typed_kernel::logging::LogLevel;

/// Representation of a log event issued by a typed behavior when testing with
/// [`BehaviorTestKit`](crate::behavior_test_kit::BehaviorTestKit).
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.CapturedLogEvent`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapturedLogEvent {
  level: LogLevel,
  message: String,
  cause: Option<FailureCause>,
  marker: Option<String>,
}

impl CapturedLogEvent {
  /// Creates a captured log event with no cause and no marker.
  ///
  /// Mirrors `CapturedLogEvent(level, message)`.
  pub fn new(level: LogLevel, message: impl Into<String>) -> Self {
    Self { level, message: message.into(), cause: None, marker: None }
  }

  /// Creates a captured log event with an optional `cause` and optional
  /// `marker` name.
  ///
  /// Mirrors `CapturedLogEvent(level, message, cause, marker)`.
  pub fn with_details(
    level: LogLevel,
    message: impl Into<String>,
    cause: Option<FailureCause>,
    marker: Option<String>,
  ) -> Self {
    Self { level, message: message.into(), cause, marker }
  }

  /// Returns the severity level of this event.
  pub fn level(&self) -> LogLevel {
    self.level
  }

  /// Returns the log message text.
  pub fn message(&self) -> &str {
    &self.message
  }

  /// Returns the failure cause attached to this event, if any.
  pub fn cause(&self) -> Option<&FailureCause> {
    self.cause.as_ref()
  }

  /// Returns the marker name attached to this event, if any.
  pub fn marker(&self) -> Option<&str> {
    self.marker.as_deref()
  }
}
