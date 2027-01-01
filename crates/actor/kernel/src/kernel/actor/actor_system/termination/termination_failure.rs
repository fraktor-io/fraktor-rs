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

//! The failure that the end of an actor system can carry.

use core::error::Error;
use core::fmt;

use crate::kernel::actor::supervision::ActorError;
use crate::kernel::user_value::UserValue;

#[cfg(test)]
#[path = "termination_failure_test.rs"]
mod tests;

/// Why the end of an actor system failed: what a log handler raised while it
/// took the report of a failed termination callback, or of a scheduler that
/// failed to stop.
///
/// Each termination callback runs in `Future.andThen`, which hands what the
/// callback throws to `reportFailure` and keeps the outcome
/// (`ActorSystem.scala:1335-1363`, `AbstractDispatcher.scala:220-224`). What
/// `reportFailure` itself throws fails the future of that `andThen`, and so
/// `whenTerminated`. The callbacks left still run, and the last failed report
/// decides.
///
/// The system has ended all the same: its actors have stopped, and every
/// termination callback has run.
pub struct TerminationFailure(UserValue<ActorError>);

impl TerminationFailure {
  pub(crate) const fn new(cause: ActorError) -> Self {
    Self(UserValue::new(cause))
  }

  /// Returns what the log handler raised.
  pub fn cause(&self) -> &ActorError {
    &self.0
  }
}

impl Clone for TerminationFailure {
  fn clone(&self) -> Self {
    Self::new(self.cause().clone())
  }
}

impl PartialEq for TerminationFailure {
  /// Compares by reference, as two [`ActorError`]s compare.
  fn eq(&self, other: &Self) -> bool {
    self.cause() == other.cause()
  }
}

impl Eq for TerminationFailure {}

impl fmt::Display for TerminationFailure {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(self.cause(), formatter)
  }
}

impl fmt::Debug for TerminationFailure {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_tuple("TerminationFailure").field(self.cause()).finish()
  }
}

impl Error for TerminationFailure {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.cause().as_source().and_then(Error::source)
  }
}
