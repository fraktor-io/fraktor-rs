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

//! Which cause of a failure a supervisor logs.

use super::InitializationWrapperKind;
use super::SupervisionFailureKind;

#[cfg(test)]
#[path = "logged_cause_test.rs"]
mod tests;

/// The cause that the log of a failure is taken from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoggedCause {
  /// The failure itself.
  Failure,
  /// The cause below the failure (`getCause`).
  Underlying,
}

impl LoggedCause {
  /// Chooses the cause whose message is logged for a failure of `kind`.
  ///
  /// `logFailure` logs the message of the cause of an
  /// `ActorInitializationException` that has one, and the message of the failure
  /// otherwise (`FaultHandling.scala:406-413`).
  #[must_use]
  pub const fn of_message(kind: SupervisionFailureKind, has_underlying: bool) -> Self {
    if kind.is_initialization() && has_underlying {
      Self::Underlying
    } else {
      Self::Failure
    }
  }

  /// Chooses the cause whose value the `Error` event of a failure of `kind`
  /// keeps: what the start of the actor threw if `wrapper` was raised around it,
  /// and the value of the failure otherwise.
  #[must_use]
  pub const fn of_value(
    kind: SupervisionFailureKind,
    wrapper: InitializationWrapperKind,
    has_underlying_value: bool,
  ) -> Self {
    if wrapper.wraps_start() {
      Self::of_message(kind, has_underlying_value)
    } else {
      Self::Failure
    }
  }
}
