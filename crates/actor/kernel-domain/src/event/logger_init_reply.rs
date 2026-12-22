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

//! The reply classification of asking a logger with `InitializeLogger`.

#[cfg(test)]
#[path = "logger_init_reply_test.rs"]
mod tests;

/// The classified outcome of asking a logger with `InitializeLogger`
/// (`event/Logging.scala:224-238`).
#[derive(Clone, Copy)]
pub enum LoggerInitReply {
  /// The logger answered `LoggerInitialized`.
  LoggerInitialized,
  /// The logger answered something other than `LoggerInitialized`.
  Unexpected,
  /// No answer arrived within `pekko.logger-startup-timeout`.
  TimedOut,
  /// The ask itself failed with an error.
  AskFailed,
}
