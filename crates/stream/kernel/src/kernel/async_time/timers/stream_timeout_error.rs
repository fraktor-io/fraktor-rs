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

//! Error of the timeout operators (`StreamTimeoutException`, `Timers.scala:58-163`).

use alloc::{format, string::String};
use core::{error::Error, fmt, time::Duration};

use fraktor_actor_kernel::kernel::actor::supervision::NoStackTrace;

use super::{coarsest_duration, StreamTimeoutKind};

/// Signals that a timeout operator failed the stream, with the original's message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamTimeoutError {
  kind: StreamTimeoutKind,
  message: String,
}

impl StreamTimeoutError {
  /// Creates the error of `kind` for `timeout` with the original's message.
  #[must_use]
  pub fn new(kind: StreamTimeoutKind, timeout: Duration) -> Self {
    let duration = coarsest_duration(timeout);
    let message = match kind {
      | StreamTimeoutKind::Initial => format!("The first element has not yet passed through in {duration}."),
      | StreamTimeoutKind::Completion => format!("The stream has not been completed in {duration}."),
      | StreamTimeoutKind::Idle => format!("No elements passed in the last {duration}."),
      | StreamTimeoutKind::Backpressure => format!("No demand signalled in the last {duration}."),
    };
    Self { kind, message }
  }

  /// Returns the timeout operator that failed.
  #[must_use]
  pub const fn kind(&self) -> StreamTimeoutKind {
    self.kind
  }

  /// Returns the message of the error.
  #[must_use]
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for StreamTimeoutError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl Error for StreamTimeoutError {}

/// The original mixes in `NoStackTrace` (`StreamTimeoutException.scala:32`).
impl NoStackTrace for StreamTimeoutError {}
