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

//! Replays `actor_system_creation_contract.qnt` in a binary that links two default
//! runtimes.

mod creation;
#[expect(dead_code, reason = "these walks have a size of their own")]
#[path = "../quint_replays/walks.rs"]
mod walks;

use std::collections::BTreeSet;

use creation::{Answer, Answers, Creation, FreshBoundaries, Place};
use fraktor_actor_kernel::kernel::{
  runtime_setup::{RuntimeSource, DEFAULT_RUNTIMES},
  sync::Arc,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayMode};
use linkme::distributed_slice;
use quint_connect::runner::{run_test, Config, RunConfig};
use walks::{Recorder, Walks, SEED};

const SPEC: &str = "../../actor/kernel/specs/interface/actor_system_creation_contract.qnt";

#[distributed_slice(DEFAULT_RUNTIMES)]
static FIRST: fn() -> Arc<dyn RuntimeSource> = || Arc::new(FreshBoundaries(Place::OnDefaultRuntime));

#[distributed_slice(DEFAULT_RUNTIMES)]
static SECOND: fn() -> Arc<dyn RuntimeSource> = || Arc::new(FreshBoundaries(Place::OnDefaultRuntime));

/// Plays walks by `step`, as `mode` gets them, and notes the answers of the kernel.
fn replay(mode: ReplayMode, step: &str, answers: &Answers) -> Walks {
  let (recorder, walks) = Recorder::over(Creation::noting(answers));
  let config = Config {
    test_name: format!("actor_system_creation {step}"),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: None,
      init: Some("initTwoDefaults".into()),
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
  let answers = Answers::default();
  let walks = replay(mode, "step", &answers);
  assert_eq!(walks.divergences, BTreeSet::new(), "the action and the fields that differ after it");
  for action in ["initTwoDefaults", "withDummy", "withRuntime", "fromSetups", "create", "createFromSetup"] {
    assert!(walks.actions.contains(action), "no walk takes {action}");
  }
  let every = [
    Answer::Created,
    Answer::RefusedName,
    Answer::RefusedGuardian,
    Answer::RefusedAmbiguousDefault,
    Answer::RefusedTwoRuntimes,
    Answer::RefusedUsedRuntime,
  ];
  assert_eq!(*answers.lock().unwrap(), every.into(), "the walks get every answer that this binary can give");
}

fn rejects_any_default(mode: ReplayMode) {
  let divergences = replay(mode, "mutantStepAnyDefault", &Answers::default()).divergences;
  assert!(!divergences.is_empty(), "no walk broke the contract at mutantAnyDefault");
  for (action, fields) in divergences {
    assert_eq!(action, "mutantAnyDefault", "the walk parts from the kernel in {fields:?}");
    assert!(fields.starts_with(&["answer".into(), "place".into()]), "{fields:?} differ");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_system_creation_with_two_defaults_matches_quint_spec() {
  matches_the_spec(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_system_creation_with_two_defaults_rejects_any_default() {
  rejects_any_default(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn actor_system_creation_with_two_defaults_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn actor_system_creation_with_two_defaults_rejects_the_cached_mutant() {
  rejects_any_default(ReplayMode::Cache);
}
