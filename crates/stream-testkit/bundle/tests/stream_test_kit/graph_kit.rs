// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays `specs/interface/graph_kit_contract.qnt` on a real [`GraphInterpreterSpecKit`] (#1267).
//!
//! After each step the replay compares the number of events that the call ran, the whole log, and what the interpreter
//! says about waiting events and its completion.
//!
//! [`GraphInterpreterSpecKit`]: fraktor_stream_testkit::testkit::graph::GraphInterpreterSpecKit

mod line;
mod seen;

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::Result as ReplayResult;

use self::{line::RealLine, seen::Seen};
use crate::stream_test_kit::mbt_support_test::{
  assert_rejects_cached_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
};

const SPEC: &str = "specs/interface/graph_kit_contract.qnt";

/// The runs of the spec, with their numbers of states. `fuzzingTakesEitherEventTest` is missing, because no seed of the
/// kit can follow a choice of the spec.
const RUNS: &[(&str, usize)] = &[
  ("stepMovesOneHopTest", 13),
  ("defaultLimitChasesToTheEndTest", 9),
  ("limitOfOneChasesOneHopTest", 9),
  ("limitOfZeroChasesNothingTest", 6),
  ("fuzzingChasesNothingTest", 9),
  ("clearedEventsDoNotComeBackTest", 11),
  ("endsAreNotChasedTest", 9),
  ("theProbeLogsTheCancellationTest", 8),
  ("theCompletionWaitsBehindItsElementTest", 12),
  ("theRestChasesBehindASingleStepTest", 8),
  ("aListCompletesBehindItsLastElementTest", 6),
  ("aPullThatTurnsIsNotChasedTest", 6),
  ("aPullAtTheSourceChasesTheElementTest", 8),
  ("anEmptyListCompletesAtItsStartTest", 4),
  ("aListLogsNoCancellationTest", 4),
];

/// The broken rules of the spec, with the first step where the real kit parts from each.
const MUTANTS: &[(&str, &str)] = &[
  (
    "mutantStepStartsTest",
    "step 1 Step.log: expected [\"PreStart(first)\",\"PreStart(second)\"], got []",
  ),
  ("mutantStepRunsAllTest", "step 3 Step.is_suspended: expected false, got true"),
  // The behavior before #4198.
  (
    "mutantEndOvertakesTest",
    "step 9 Step.log: expected [\"PreStart(first)\",\"PreStart(second)\"], got [\"PreStart(first)\",\"PreStart(second)\",\"OnNext(sink, 1)\"]",
  ),
  ("mutantIgnoresTheLimitTest", "step 3 StepAll.ran: expected 1, got 2"),
  ("mutantFuzzingChasesTest", "step 3 StepAll.ran: expected 1, got 3"),
  ("mutantStepAllStopsTest", "step 3 StepAll.is_suspended: expected true, got false"),
  (
    "mutantLosesThePullTest",
    "step 3 StepAll.log: expected [\"PreStart(first)\",\"PreStart(second)\"], got [\"PreStart(first)\",\"PreStart(second)\",\"RequestOne(source)\"]",
  ),
  (
    "mutantSilentProbeTest",
    "step 3 StepAll.log: expected [\"PreStart(first)\",\"PreStart(second)\"], got [\"PreStart(first)\",\"PreStart(second)\",\"RequestOne(source)\"]",
  ),
  ("mutantListStaysOpenTest", "step 3 StepAll.is_completed: expected false, got true"),
  ("mutantClearKeepsOneTest", "step 2 ClearEvents.log: expected [\"PreStart(second)\"], got []"),
];

#[derive(Default)]
struct GraphKit(Option<RealLine>);

impl ReplayDriver for GraphKit {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    match (&mut self.0, step.action_taken()) {
      | (line, "Open") => *line = Some(RealLine::open(pick(step, "chase"), pick(step, "source"))),
      | (Some(line), "Finish") => line.finish(pick(step, "how")),
      | (Some(line), action) => line.perform(action),
      | (None, action) => panic!("`{action}` comes before a kit is open"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(self.0.as_ref().expect("a kit is open").seen())
  }
}

#[test]
fn graph_kit_follows_the_cached_runs() {
  replay_cached_runs(SPEC, RUNS, GraphKit::default);
}

#[test]
fn graph_kit_rejects_the_cached_mutants() {
  assert_rejects_cached_mutants(SPEC, MUTANTS, GraphKit::default);
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn graph_kit_replays_the_runs() {
  replay_mbt(SPEC, RUNS, GraphKit::default);
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn graph_kit_rejects_the_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, GraphKit::default);
}
