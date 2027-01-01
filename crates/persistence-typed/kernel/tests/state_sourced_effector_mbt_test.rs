// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays the contract of a state-sourced aggregate against the real actor.
#[expect(dead_code, reason = "The standalone suite uses a subset of the shared effector test harness")]
mod effector {
  mod aggregate_fixture;
  mod four_phase_host;
  mod mbt_support_test;
  mod threadless_boundary;

  pub(crate) use aggregate_fixture::{
    persistence_setup, run_until_idle, test_kit_with_setup, Answer, HeldJournal, TestKit,
  };
  pub(crate) use four_phase_host::{Host, PATIENCE};
  pub(crate) use mbt_support_test::{assert_rejects_mutants, pick, replay_cached, replay_mbt, Mutant, ReplayDriver};
  pub(crate) use threadless_boundary::ThreadlessBoundary;
}

use effector as aggregate_fixture;
use effector as mbt_support_test;
use effector as threadless_boundary;

mod state_sourced_effector {
  mod held_store;
  mod replay;

  pub(crate) use held_store::{now, HeldStore, InStore};
}

mod leftover_drop {
  mod child_process_test;
  mod held_snapshots;
  mod replay;
  mod stage;
}
