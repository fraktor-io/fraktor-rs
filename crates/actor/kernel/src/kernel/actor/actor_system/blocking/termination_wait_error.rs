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
//! no end.

use core::error::Error;
use core::fmt;

use crate::kernel::actor::actor_system::termination::TerminationFailure;

#[cfg(test)]
#[path = "termination_wait_error_test.rs"]
mod tests;

/// The reason a blocking wait for a terminated system returned no end.
///
/// Mirrors the blocking read a caller of `ActorSystem.getWhenTerminated`
/// makes through the `CompletionStage` bridge (`ActorSystem.scala:1034`).
/// After a failure of the root guardian the system never terminates, so every
/// wait for its end comes to the limit of the caller. The error that the failure
/// logs tells this from an end that is only slow.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum TerminationWaitError {
  /// The caller's waiting limit elapsed before the system terminated.
  WaitTimedOut,
  /// The system terminated, and its end failed, as `Await.result` throws the
  /// failure of `whenTerminated`.
  Failed(TerminationFailure),
}

impl fmt::Display for TerminationWaitError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::WaitTimedOut => formatter.write_str("the actor system did not terminate within the wait limit"),
      | Self::Failed(_) => formatter.write_str("the actor system terminated with a failure"),
    }
  }
}

impl Error for TerminationWaitError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    match self {
      | Self::WaitTimedOut => None,
      | Self::Failed(failure) => Some(failure),
    }
  }
}
