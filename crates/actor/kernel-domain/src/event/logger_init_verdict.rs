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

//! The pure verdict for whether a logger starts after `InitializeLogger`.

use super::LoggerInitReply;

#[cfg(test)]
#[path = "logger_init_verdict_test.rs"]
mod tests;

/// The verdict `LoggingBus.addLogger` reaches from a logger's reply to
/// `InitializeLogger` (`event/Logging.scala:224-241`, Issue #1925).
#[derive(Clone, Copy)]
pub enum LoggerInitVerdict {
  /// Subscribe the logger to the accepted log levels.
  Start,
  /// Publish the timeout `Warning` and fail with `LoggerInitializationException`.
  FailWithWarning,
  /// Fail with `LoggerInitializationException` without publishing a `Warning`.
  FailUnexpected,
  /// Fail with `ConfigurationException` from the ask failure without a `Warning`.
  FailAsk,
}

impl LoggerInitVerdict {
  /// Decides whether the logger starts and whether a timeout `Warning` is
  /// published, matching `LoggingBus.addLogger` (`event/Logging.scala:224-241`).
  pub const fn decide(reply: LoggerInitReply) -> Self {
    match reply {
      | LoggerInitReply::LoggerInitialized => Self::Start,
      | LoggerInitReply::TimedOut => Self::FailWithWarning,
      | LoggerInitReply::Unexpected => Self::FailUnexpected,
      | LoggerInitReply::AskFailed => Self::FailAsk,
    }
  }

  /// Returns whether the logger is accepted and subscribed.
  pub const fn should_start(self) -> bool {
    matches!(self, Self::Start)
  }

  /// Returns whether the stream publishes the startup timeout `Warning`.
  pub const fn should_warn(self) -> bool {
    matches!(self, Self::FailWithWarning)
  }
}
