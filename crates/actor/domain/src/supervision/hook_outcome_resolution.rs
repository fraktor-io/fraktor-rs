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

//! Pure classification of an actor hook invocation outcome.

#[cfg(test)]
#[path = "hook_outcome_resolution_test.rs"]
mod tests;

/// The classified outcome of running one actor hook under an optional panic
/// catcher.
///
/// Mirrors the single failure funnel of Pekko's `ActorCell.aroundReceive` and
/// lifecycle hooks (`ActorCell.scala:569-585`, `dungeon/FaultHandling.scala:215-233`):
/// a panic caught by the execution host and an explicit `Err(ActorError)` both
/// converge to failure, and an active `DeathPact` overrides either failure
/// cause. When neither a panic nor an error occurred, the hook completed
/// normally.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HookOutcomeResolution {
  /// The hook returned `Ok(())` without unwinding.
  Completed,
  /// The hook unwound and the catcher captured the panic payload.
  Panic,
  /// The hook returned `Err(ActorError)` without unwinding.
  ActorError,
  /// The hook failed and left a `Terminated` message unhandled (`DeathPact`).
  DeathPact,
}

impl HookOutcomeResolution {
  /// Resolves the outcome of one hook invocation from its raw signals.
  ///
  /// Priority order:
  /// 1. If `caught_panic` is `true`, the hook failed via panic (overridden to [`Self::DeathPact`]
  ///    when `has_death_pact` is `true`).
  /// 2. Otherwise, if `returned_error` is `true`, the hook failed via [`Self::ActorError`]
  ///    (overridden to [`Self::DeathPact`] when `has_death_pact` is `true`), regardless of whether
  ///    a panic catcher is installed (`std` or `no_std`).
  /// 3. Otherwise, the hook [`Self::Completed`] normally.
  #[must_use]
  pub const fn resolve(caught_panic: bool, returned_error: bool, has_death_pact: bool) -> Self {
    if caught_panic {
      if has_death_pact {
        Self::DeathPact
      } else {
        Self::Panic
      }
    } else if returned_error {
      if has_death_pact {
        Self::DeathPact
      } else {
        Self::ActorError
      }
    } else {
      Self::Completed
    }
  }

  /// Returns whether this resolution represents a failure that enters
  /// supervision or failure reporting.
  #[must_use]
  pub const fn is_failed(self) -> bool {
    !matches!(self, Self::Completed)
  }
}
