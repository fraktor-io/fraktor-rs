// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The log events that are logged with a throwable (`event/slf4j/Slf4jLogger.scala:94-128`).

use super::{LogEventKind, LoggedCause};

#[cfg(test)]
#[path = "throwable_decision_test.rs"]
mod tests;

/// Decides whether `Slf4jLogger.receive` hands the cause of a log event to
/// SLF4J as the `Throwable`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThrowableDecision;

impl ThrowableDecision {
  /// Returns whether an event of `kind` that names `cause` is logged with that
  /// cause as its throwable.
  ///
  /// An error is, unless its cause is `Error.NoCause` (`Slf4jLogger.scala:94-105`),
  /// and a warning is with any cause (`Slf4jLogger.scala:107-118`). An info or a
  /// debug event never is (`Slf4jLogger.scala:120-128`).
  pub const fn has_throwable(kind: LogEventKind, cause: LoggedCause) -> bool {
    match kind {
      | LogEventKind::Error => matches!(cause, LoggedCause::Real),
      | LogEventKind::Warning => matches!(cause, LoggedCause::NoCause | LoggedCause::Real),
      | LogEventKind::Info | LogEventKind::Debug => false,
    }
  }
}
