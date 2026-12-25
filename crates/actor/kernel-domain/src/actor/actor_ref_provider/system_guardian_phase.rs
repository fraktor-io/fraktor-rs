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

//! Pure phase state machine for `/system`'s termination hooks
//! (`LocalActorRefProvider.SystemGuardian`, `ActorRefProvider.scala:338-381`).

use super::{SystemGuardianAction, SystemGuardianEvent};

#[cfg(test)]
#[path = "system_guardian_phase_test.rs"]
mod tests;

/// Lifecycle phase of the system guardian `/system`.
///
/// Mirrors Pekko's `SystemGuardian.receive` (`Running`) and
/// `SystemGuardian.terminating` (`Terminating` -> `Stopped`), ensuring that
/// hooks are notified at most once and `/system` stops default loggers and
/// itself exactly once when no hook remains (`ActorRefProvider.scala:338-381`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum SystemGuardianPhase {
  /// `/user` is still running; hooks may register and `StopChild` is handled.
  Running,
  /// `/user` has terminated; `/system` waits for every registered hook to
  /// answer `TerminationHookDone` or terminate.
  Terminating,
  /// All hooks have finished and `/system` has initiated stopping its loggers
  /// and itself.
  Stopped,
}

impl SystemGuardianPhase {
  /// Advances the phase for `event` and returns the next phase together with
  /// the action `/system` must perform (`ActorRefProvider.scala:344-381`).
  #[must_use]
  pub const fn transition(self, event: SystemGuardianEvent) -> (Self, SystemGuardianAction) {
    match self {
      | Self::Running => match event {
        | SystemGuardianEvent::RegisterHook { from_dead_letters: true, .. } => {
          (Self::Running, SystemGuardianAction::Unhandled)
        },
        | SystemGuardianEvent::RegisterHook { from_dead_letters: false, is_self: true } => {
          (Self::Running, SystemGuardianAction::Ignore)
        },
        | SystemGuardianEvent::RegisterHook { from_dead_letters: false, is_self: false } => {
          (Self::Running, SystemGuardianAction::RegisterAndWatchHook)
        },
        | SystemGuardianEvent::StopChild => (Self::Running, SystemGuardianAction::StopChild),
        | SystemGuardianEvent::UserTerminated { has_hooks: true } => {
          (Self::Terminating, SystemGuardianAction::NotifyHooks)
        },
        | SystemGuardianEvent::UserTerminated { has_hooks: false } => {
          (Self::Stopped, SystemGuardianAction::StopLoggersAndSelf)
        },
        | SystemGuardianEvent::HookTerminated { .. } => (Self::Running, SystemGuardianAction::RemoveHook),
        | SystemGuardianEvent::HookDone { .. } | SystemGuardianEvent::Other => {
          (Self::Running, SystemGuardianAction::Unhandled)
        },
      },
      | Self::Terminating => match event {
        | SystemGuardianEvent::HookDone { remaining_hooks_after_removal: 0 }
        | SystemGuardianEvent::HookTerminated { remaining_hooks_after_removal: 0 } => {
          (Self::Stopped, SystemGuardianAction::StopLoggersAndSelf)
        },
        | SystemGuardianEvent::HookDone { .. } | SystemGuardianEvent::HookTerminated { .. } => {
          (Self::Terminating, SystemGuardianAction::RemoveHook)
        },
        | SystemGuardianEvent::UserTerminated { .. } => (Self::Terminating, SystemGuardianAction::Ignore),
        | SystemGuardianEvent::RegisterHook { .. } | SystemGuardianEvent::StopChild | SystemGuardianEvent::Other => {
          (Self::Terminating, SystemGuardianAction::Unhandled)
        },
      },
      | Self::Stopped => match event {
        | SystemGuardianEvent::UserTerminated { .. }
        | SystemGuardianEvent::HookTerminated { .. }
        | SystemGuardianEvent::HookDone { .. } => (Self::Stopped, SystemGuardianAction::Ignore),
        | SystemGuardianEvent::RegisterHook { .. } | SystemGuardianEvent::StopChild | SystemGuardianEvent::Other => {
          (Self::Stopped, SystemGuardianAction::Unhandled)
        },
      },
    }
  }
}
