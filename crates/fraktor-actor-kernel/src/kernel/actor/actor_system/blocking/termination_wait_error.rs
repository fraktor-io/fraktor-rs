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

//! The reason a blocking wait for the end of an actor system returned
//! nothing.

use core::error::Error;
use core::fmt;

#[cfg(test)]
#[path = "termination_wait_error_test.rs"]
mod tests;

/// The reason a blocking wait for a terminated system returned nothing.
///
/// Mirrors the blocking read a caller of `ActorSystem.getWhenTerminated`
/// makes through the `CompletionStage` bridge (`ActorSystem.scala:1034`).
/// It only covers the caller's waiting limit. A system that ended because
/// its root guardian failed answers `Err(TerminationFailure)` as the
/// outcome of the wait, not as this error, so a caller can tell "the system
/// has not ended yet" from "the system ended badly".
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TerminationWaitError {
  /// The caller's waiting limit elapsed before the system terminated.
  WaitTimedOut,
}

impl fmt::Display for TerminationWaitError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::WaitTimedOut => formatter.write_str("the actor system did not terminate within the wait limit"),
    }
  }
}

impl Error for TerminationWaitError {}
