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

//! Pure supervision policy decision mapping from failure kinds to directives.

use super::{SupervisionDirective, SupervisionFailureKind};

#[cfg(test)]
#[path = "supervision_policy_test.rs"]
mod tests;

/// The built-in decision policy of a `SupervisorStrategy`.
///
/// Mirrors Pekko's `defaultStrategy`, `stoppingStrategy`, `OneForOneStrategy`,
/// and `AllForOneStrategy` default mappings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SupervisionPolicy {
  /// Pekko `SupervisorStrategy.defaultStrategy` / `defaultDecider`.
  Default,
  /// Pekko `SupervisorStrategy.stoppingStrategy`.
  StopAlways,
  /// Pekko `AllForOneStrategy` default decider.
  AllForOne,
  /// Pekko `OneForOneStrategy` default decider, parameterized by whether
  /// initialization failures are restarted.
  OneForOne {
    /// Whether `Initialization` failures map to `Restart` instead of `Stop`.
    restart_initialization_failures: bool,
  },
}

impl SupervisionPolicy {
  /// Maps a failure kind to the directive of Pekko's `defaultDecider`
  /// (`actor/FaultHandling.scala:218-232`).
  #[must_use]
  pub const fn default_directive(failure: SupervisionFailureKind) -> SupervisionDirective {
    match failure {
      | SupervisionFailureKind::MessageHandling => SupervisionDirective::Restart,
      | SupervisionFailureKind::Initialization
      | SupervisionFailureKind::Killed
      | SupervisionFailureKind::DeathPact
      | SupervisionFailureKind::PostRestart => SupervisionDirective::Stop,
      | SupervisionFailureKind::NonException => SupervisionDirective::Escalate,
    }
  }

  /// Decides the directive for `failure` under this policy.
  #[must_use]
  pub const fn decide(self, failure: SupervisionFailureKind) -> SupervisionDirective {
    match self {
      | Self::Default => Self::default_directive(failure),
      | Self::StopAlways => match failure {
        | SupervisionFailureKind::NonException => SupervisionDirective::Escalate,
        | SupervisionFailureKind::Initialization
        | SupervisionFailureKind::Killed
        | SupervisionFailureKind::DeathPact
        | SupervisionFailureKind::MessageHandling
        | SupervisionFailureKind::PostRestart => SupervisionDirective::Stop,
      },
      | Self::AllForOne => match failure {
        | SupervisionFailureKind::PostRestart => SupervisionDirective::Stop,
        | SupervisionFailureKind::NonException => SupervisionDirective::Escalate,
        | SupervisionFailureKind::Initialization
        | SupervisionFailureKind::Killed
        | SupervisionFailureKind::DeathPact
        | SupervisionFailureKind::MessageHandling => SupervisionDirective::Restart,
      },
      | Self::OneForOne { restart_initialization_failures } => match failure {
        | SupervisionFailureKind::PostRestart => SupervisionDirective::Stop,
        | SupervisionFailureKind::Initialization => {
          if restart_initialization_failures {
            SupervisionDirective::Restart
          } else {
            SupervisionDirective::Stop
          }
        },
        | SupervisionFailureKind::Killed
        | SupervisionFailureKind::DeathPact
        | SupervisionFailureKind::MessageHandling
        | SupervisionFailureKind::NonException => SupervisionDirective::Restart,
      },
    }
  }
}
