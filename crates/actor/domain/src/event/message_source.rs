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

//! The text that `Slf4jLogger` logs as the message of an event (`event/slf4j/Slf4jLogger.scala:94-128`).

use super::{LogEventKind, LoggedCause, ThrowableDecision};

#[cfg(test)]
#[path = "message_source_test.rs"]
mod tests;

/// Where the text comes from that `Slf4jLogger.receive` logs as the message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageSource {
  /// The message of the event.
  Event,
  /// The message of the throwable that the event is logged with.
  Throwable,
  /// The text `null`, which SLF4J writes for a missing argument of `"{}"`.
  NullArgument,
  /// Nowhere: SLF4J gets `null` itself as the message.
  Missing,
}

impl MessageSource {
  /// Returns the source of the text for an event of `kind` with `cause`, which
  /// has a message when `has_message`, and whose cause has one when
  /// `has_cause_message`.
  ///
  /// An error or a warning without a message takes the one of the throwable it
  /// is logged with (`Slf4jLogger.scala:94-118`). An info or a debug event is
  /// logged as `"{}"` with its message as the argument (`Slf4jLogger.scala:120-128`).
  pub const fn of(kind: LogEventKind, cause: LoggedCause, has_message: bool, has_cause_message: bool) -> Self {
    if has_message {
      return Self::Event;
    }
    match kind {
      | LogEventKind::Info | LogEventKind::Debug => Self::NullArgument,
      | LogEventKind::Error | LogEventKind::Warning => {
        if has_cause_message && ThrowableDecision::has_throwable(kind, cause) {
          Self::Throwable
        } else {
          Self::Missing
        }
      },
    }
  }
}
