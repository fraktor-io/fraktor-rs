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

//! Pure strategy-selection precedence for `Executor::choose_decision`.

use core::fmt;

use super::StrategySelectionInput;

#[cfg(test)]
#[path = "strategy_selection_test.rs"]
mod tests;

/// Which supervision strategy and evaluation mode `Executor::choose_decision`
/// applies to a child failure.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum StrategySelection {
  /// Evaluate the spawn strategy's decider under the catcher with `AllForOne::Spawned`.
  SpawnDeciderAllForOne,
  /// Evaluate the spawn strategy's decider under the catcher with `AllForOne::None`.
  SpawnDeciderOneForOne,
  /// Evaluate the governing strategy's decider under the catcher with `AllForOne::Governing`.
  GoverningDeciderAllForOne,
  /// Evaluate the governing strategy's decider under the catcher with `AllForOne::None`.
  GoverningDeciderOneForOne,
  /// Apply the spawn strategy's built-in policy (`strategy.decide(kind)`).
  SpawnPolicy,
  /// Apply the governing strategy's built-in policy (`strategy.decide(kind)`).
  GoverningPolicy,
  /// Apply `SupervisorStrategy::default_strategy().decide(kind)`.
  DefaultPolicy,
}

impl fmt::Debug for StrategySelection {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::SpawnDeciderAllForOne => f.write_str("SpawnDeciderAllForOne"),
      | Self::SpawnDeciderOneForOne => f.write_str("SpawnDeciderOneForOne"),
      | Self::GoverningDeciderAllForOne => f.write_str("GoverningDeciderAllForOne"),
      | Self::GoverningDeciderOneForOne => f.write_str("GoverningDeciderOneForOne"),
      | Self::SpawnPolicy => f.write_str("SpawnPolicy"),
      | Self::GoverningPolicy => f.write_str("GoverningPolicy"),
      | Self::DefaultPolicy => f.write_str("DefaultPolicy"),
    }
  }
}

impl StrategySelection {
  /// Selects which strategy decides a child failure from `input`.
  ///
  /// Precedence matches `Executor::choose_decision`:
  /// 1. `PostRestart` failures ignore any spawn-attached strategy.
  /// 2. Below `/user` (`parent_not_top`), an effective spawn strategy runs first.
  /// 3. Otherwise, an all-for-one strategy runs (governing before spawn).
  /// 4. Otherwise, a custom decider runs (governing before spawn; spawn only on
  ///    escalation or initialization failure).
  /// 5. Otherwise, fall back to the built-in policy (spawn, then governing, then default).
  #[must_use]
  pub const fn select(input: StrategySelectionInput) -> Self {
    let effective_has_spawn = if input.failure_kind.is_post_restart() { false } else { input.has_spawn };
    let use_parent_spawn = if input.parent_not_top { effective_has_spawn } else { false };
    let use_governing_afo = if input.has_governing { input.governing_is_all_for_one } else { false };
    let use_spawn_afo = if effective_has_spawn { input.spawn_is_all_for_one } else { false };
    let use_governing_custom = if input.has_governing { input.governing_has_custom_decider } else { false };
    let spawn_speaks = if input.escalation { true } else { input.failure_kind.is_initialization() };
    let spawn_custom_active = if input.spawn_has_custom_decider { spawn_speaks } else { false };
    let use_spawn_custom = if effective_has_spawn { spawn_custom_active } else { false };
    if use_parent_spawn {
      if input.spawn_is_all_for_one {
        Self::SpawnDeciderAllForOne
      } else {
        Self::SpawnDeciderOneForOne
      }
    } else if use_governing_afo {
      Self::GoverningDeciderAllForOne
    } else if use_spawn_afo {
      Self::SpawnDeciderAllForOne
    } else if use_governing_custom {
      Self::GoverningDeciderOneForOne
    } else if use_spawn_custom {
      Self::SpawnDeciderOneForOne
    } else if effective_has_spawn {
      Self::SpawnPolicy
    } else if input.has_governing {
      Self::GoverningPolicy
    } else {
      Self::DefaultPolicy
    }
  }

  /// Returns whether this selection uses the spawn-attached strategy.
  #[must_use]
  pub const fn uses_spawn_strategy(self) -> bool {
    match self {
      | Self::SpawnDeciderAllForOne | Self::SpawnDeciderOneForOne | Self::SpawnPolicy => true,
      | Self::GoverningDeciderAllForOne
      | Self::GoverningDeciderOneForOne
      | Self::GoverningPolicy
      | Self::DefaultPolicy => false,
    }
  }
}
