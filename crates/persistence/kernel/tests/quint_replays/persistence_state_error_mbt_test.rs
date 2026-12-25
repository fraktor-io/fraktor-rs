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

//! Replay `DurableStateError::is_revision_conflict` classification across equal/unequal revisions
//! and all non-conflict error variants.

use fraktor_persistence_port::durable_state::DurableStateError;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "../port/specs/interface/persistence_state_error_contract.qnt";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Output {
  error_kind: String,
  expected: u64,
  actual: u64,
  conflict: bool,
}

fn observe(error: Option<&DurableStateError>) -> Output {
  match error {
    | None => Output { error_kind: "none".into(), expected: 0, actual: 0, conflict: false },
    | Some(err) => {
      let (error_kind, expected, actual) = match err {
        | DurableStateError::RevisionConflict { expected, actual } => ("revision_conflict", *expected, *actual),
        | DurableStateError::Rejected(_) => ("rejected", 0, 0),
        | DurableStateError::IoFailure(_) => ("io_failure", 0, 0),
        | DurableStateError::Serialization(_) => ("serialization", 0, 0),
        | DurableStateError::Unavailable(_) => ("unavailable", 0, 0),
      };
      Output { error_kind: error_kind.into(), expected, actual, conflict: err.is_revision_conflict() }
    },
  }
}

fn build_other_variant(kind: &str) -> DurableStateError {
  match kind {
    | "rejected" => DurableStateError::Rejected("rejected".into()),
    | "io_failure" => DurableStateError::IoFailure("io failure".into()),
    | "serialization" => DurableStateError::Serialization("serialization failure".into()),
    | "unavailable" => DurableStateError::Unavailable("unavailable".into()),
    | other => panic!("unknown non-conflict variant {other}"),
  }
}

#[derive(Default)]
struct StateError(Option<DurableStateError>);

impl ReplayDriver for StateError {
  type State = Output;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.0 = match step.action_taken() {
      | "Init" => None,
      | "ClassifyConflict" => {
        Some(DurableStateError::RevisionConflict { expected: pick(step, "exp"), actual: pick(step, "act") })
      },
      | "ClassifyOther" => Some(build_other_variant(&pick::<String>(step, "kind"))),
      | other => panic!("unknown stimulus {other}"),
    };
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(observe(self.0.as_ref()))
  }
}

impl Driver for StateError {
  type State = Output;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<StateError> for Output {
  fn from_driver(driver: &StateError) -> Result<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn state_error_replays_all_runs() {
  let runs = [("conflictRevisionsTest", 5), ("otherVariantsTest", 5), ("mixedClassificationTest", 7)];
  replay_mbt(SPEC, &runs, StateError::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn state_error_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugRequireUnequalRevisions",
      run: "conflictRevisionsTest",
      edits: &[("conflict' = true", "conflict' = (exp != act)")],
      violates: ("conflictMatchesKind", "classifyConflict"),
      diverges: "conflictRevisionsTest step 1 ClassifyConflict.conflict: expected false, got true",
    },
    Mutant {
      name: "BugClassifyOtherAsConflict",
      run: "otherVariantsTest",
      edits: &[(
        "errorKind' = kind, expected' = 0, actual' = 0, conflict' = false",
        "errorKind' = kind, expected' = 0, actual' = 0, conflict' = (kind == \"rejected\")",
      )],
      violates: ("conflictMatchesKind", "classifyOther"),
      diverges: "otherVariantsTest step 1 ClassifyOther.conflict: expected true, got false",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, StateError::default);
}
