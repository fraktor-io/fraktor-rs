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

use std::fmt;

use fraktor_actor_kernel::kernel::{
  actor::supervision::FailureCause,
  drop_one_by_one::{DropOneByOne, FailureChain},
};
use fraktor_actor_typed_kernel::logging::LogLevel;

/// Representation of a log event issued by a typed behavior when testing with
/// [`BehaviorTestKit`](crate::behavior_test_kit::BehaviorTestKit).
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.CapturedLogEvent`.
///
/// The cause holds values of the user, whose drop may panic. The log may be the last one to hold
/// them, so the event lets go of each of them by itself.
#[derive(Clone, PartialEq, Eq)]
pub struct CapturedLogEvent {
  level: LogLevel,
  message: String,
  cause: DropOneByOne<FailureChain<FailureCause>>,
  marker: Option<String>,
}

impl CapturedLogEvent {
  /// Creates a captured log event with no cause and no marker.
  ///
  /// Mirrors `CapturedLogEvent(level, message)`.
  pub fn new(level: LogLevel, message: impl Into<String>) -> Self {
    Self::with_details(level, message, None, None)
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
    Self { level, message: message.into(), cause: DropOneByOne(FailureChain::new(cause)), marker }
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
    self.cause.outermost()
  }

  /// Returns the marker name attached to this event, if any.
  pub fn marker(&self) -> Option<&str> {
    self.marker.as_deref()
  }
}

impl fmt::Debug for CapturedLogEvent {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("CapturedLogEvent")
      .field("level", &self.level)
      .field("message", &self.message)
      .field("cause", &self.cause())
      .field("marker", &self.marker)
      .finish()
  }
}
