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

//! Replays `actor_system_creation_contract.qnt` in a binary that links no default
//! runtime.

mod creation;
#[expect(dead_code, reason = "these walks have a size of their own")]
#[path = "../quint_replays/walks.rs"]
mod walks;

use std::collections::BTreeSet;

use creation::{Answer, Answers, Creation};
use fraktor_actor_kernel::kernel::runtime_setup::DEFAULT_RUNTIMES;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayMode};
use quint_connect::runner::{run_test, Config, RunConfig};
use walks::{Recorder, Walks, SEED};

const SPEC: &str = "../../actor/kernel/specs/interface/actor_system_creation_contract.qnt";

/// Plays walks by `step`, as `mode` gets them, and notes the answers of the kernel.
fn replay(mode: ReplayMode, step: &str, answers: &Answers) -> Walks {
  let (recorder, walks) = Recorder::over(Creation::noting(answers));
  let config = Config {
    test_name: format!("actor_system_creation {step}"),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: None,
      init: Some("init".into()),
      step: Some(step.into()),
      max_samples: Some(50),
      max_steps: Some(8),
      seed: SEED.into(),
    },
  };
  walks.finish(match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder),
    | ReplayMode::Live => run_test(recorder, config),
  })
}

fn matches_the_spec(mode: ReplayMode) {
  assert_eq!(DEFAULT_RUNTIMES.len(), 0);
  let answers = Answers::default();
  let walks = replay(mode, "step", &answers);
  assert_eq!(walks.divergences, BTreeSet::new(), "the action and the fields that differ after it");
  let actions = ["init", "withDummy", "withRuntime", "fromSetups", "create", "createFromSetup"];
  assert_eq!(walks.actions, actions.map(String::from).into(), "the walks take every action");
  let every = [
    Answer::Created,
    Answer::RefusedName,
    Answer::RefusedGuardian,
    Answer::RefusedNoRuntime,
    Answer::RefusedTwoRuntimes,
    Answer::RefusedUsedRuntime,
  ];
  assert_eq!(*answers.lock().unwrap(), every.into(), "the walks get every answer that this binary can give");
}

/// Each broken rule parts from the kernel at its own action, and only where that rule
/// shows.
fn rejects_each_mutant(mode: ReplayMode) {
  for (step, action, fields) in [
    ("mutantStepFirstRuntimeStays", "mutantFirstRuntimeStays", &["runtime"][..]),
    ("mutantStepBothAccepted", "mutantBothAccepted", &["answer", "place", "seen"]),
    ("mutantStepBoundaryUsedAgain", "mutantBoundaryUsedAgain", &["answer", "place", "seen"]),
  ] {
    let divergences = replay(mode, step, &Answers::default()).divergences;
    assert!(!divergences.is_empty(), "no walk of {step} broke the contract at {action}");
    for (at, differing) in divergences {
      assert_eq!(at, action, "{step} parts from the kernel at another action, in {differing:?}");
      // The set may hold no dummy, and then a system that is refused shows none either.
      let expected = fields.iter().filter(|field| **field != "seen" || differing.iter().any(|seen| seen == "seen"));
      assert!(differing.iter().eq(expected), "{action}: {differing:?} differ");
    }
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_system_creation_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_system_creation_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn actor_system_creation_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn actor_system_creation_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
