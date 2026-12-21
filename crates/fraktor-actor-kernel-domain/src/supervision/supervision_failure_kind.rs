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

//! Pure classification of the failure kind a child raised.

use core::fmt;

#[cfg(test)]
#[path = "supervision_failure_kind_test.rs"]
mod tests;

/// The kind of failure a child raised, as supervision policies distinguish it.
///
/// Mirrors `org.apache.pekko.actor.SupervisorStrategy.defaultDecider`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SupervisionFailureKind {
  /// Failure during actor creation or `preStart` (`ActorInitializationException`).
  Initialization,
  /// Failure caused by `Kill` (`ActorKilledException`).
  Killed,
  /// Failure caused by unhandled `Terminated` (`DeathPactException`).
  DeathPact,
  /// Failure while handling a regular message.
  MessageHandling,
  /// Failure during `postRestart` or recreation (`PostRestartException`).
  PostRestart,
  /// Non-exception failure (non-fatal `java.lang.Error` in Pekko).
  NonException,
}

impl fmt::Debug for SupervisionFailureKind {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Initialization => f.write_str("Initialization"),
      | Self::Killed => f.write_str("Killed"),
      | Self::DeathPact => f.write_str("DeathPact"),
      | Self::MessageHandling => f.write_str("MessageHandling"),
      | Self::PostRestart => f.write_str("PostRestart"),
      | Self::NonException => f.write_str("NonException"),
    }
  }
}

impl SupervisionFailureKind {
  /// Returns whether this failure is a [`Self::PostRestart`] failure.
  #[must_use]
  pub const fn is_post_restart(self) -> bool {
    match self {
      | Self::PostRestart => true,
      | Self::Initialization | Self::Killed | Self::DeathPact | Self::MessageHandling | Self::NonException => false,
    }
  }

  /// Returns whether this failure is an [`Self::Initialization`] failure.
  #[must_use]
  pub const fn is_initialization(self) -> bool {
    match self {
      | Self::Initialization => true,
      | Self::Killed | Self::DeathPact | Self::MessageHandling | Self::PostRestart | Self::NonException => false,
    }
  }
}
