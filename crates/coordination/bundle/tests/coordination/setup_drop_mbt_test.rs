// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `crates/actor/kernel/specs/boundary/named_values_drop_boundary.qnt` on a real
//! `CoordinationSetup`, which holds a function of the user for each implementation of a lease (#4028).

use fraktor_coordination::lease::{config::CoordinationSetup, LeaseError};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

use crate::{
  cached_walks::{self, CachedStep},
  named_values::{chosen, differences_at, every_way, Differences, Held, Log, Name, Observed, Table, Values, Walks},
};

/// An implementation has one function, and a later one takes its place.
impl Table for CoordinationSetup {
  fn make() -> Self {
    Self::new()
  }

  fn give(self, name: Name, values: &mut Values) -> Self {
    let held = values.next();
    self.with_implementation(&format!("{name:?}"), move |_, _| {
      Held::stay(&held);
      Err(LeaseError::Failed(String::from("no lease")))
    })
  }
}

const MAIN: &str = "named_values_drop_boundary";
const SPEC: &str = "../../actor/kernel/specs/boundary/named_values_drop_boundary.qnt";

/// Takes the steps of the walks on a real setup.
struct SetupDriver(Walks<CoordinationSetup>);

/// The variable of the model.
#[derive(Deserialize)]
struct Model {
  state: Observed,
}

impl SetupDriver {
  fn replay_cached(mut self, step: &str) {
    let steps = cached_walks::steps(MAIN, step);
    let taken = steps.len();
    for CachedStep { action, picks, state } in steps {
      self.0.take(&action, chosen(picks.get("name")), chosen(picks.get("end")));
      let model = Model::deserialize(state).expect("a state of the model");
      assert_eq!(self.0.observed(), model.state, "the trail notes the differences");
    }
    cached_walks::record_evidence(SPEC, taken);
  }
}

impl Driver for SetupDriver {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], ..DriverConfig::default() }
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    let pick = |name| step.nondet_picks.get(name);
    self.0.take(&step.action_taken, chosen(pick("name")), chosen(pick("end")));
    Ok(())
  }
}

impl State<SetupDriver> for Observed {
  fn from_driver(driver: &SetupDriver) -> QuintResult<Self> {
    Ok(driver.0.observed())
  }
}

/// Where the walks come from.
#[derive(Clone, Copy)]
enum Mode {
  Live,
  Cache,
}

fn replay(mode: Mode, step: &str, max_steps: usize) -> Log {
  let (walks, log) = Walks::new();
  let gen_config = RunConfig {
    spec: SPEC.to_string(),
    main: Some(MAIN.to_string()),
    init: None,
    step: Some(step.to_string()),
    max_samples: Some(300),
    max_steps: Some(max_steps),
    seed: "0x4028".to_string(),
  };
  let config = Config { test_name: format!("{MAIN}::{step}"), gen_config };
  match mode {
    | Mode::Cache => SetupDriver(walks).replay_cached(step),
    | Mode::Live => run_test(SetupDriver(walks), config).unwrap_or_else(|error| panic!("{error:#}")),
  }
  log.take()
}

fn matches_the_spec(mode: Mode) {
  let log = replay(mode, "stepOfSingles", 7);
  assert_eq!(log.differences, Differences::new(), "the implementations go as {MAIN}.qnt says");
  assert_eq!(log.taken, every_way("makeSingles", &[0, 1]), "what the walks do with the implementations");
}

fn rejects_each_mutant(mode: Mode) {
  let mutants =
    ["mutantSecondPanicAborts", "mutantPanicLeavesRest", "mutantDropHidesOwnPanic", "mutantTakenNameFailsCaller"];
  let log = replay(mode, "mutantStepOfSingles", 6);
  assert_eq!(log.differences, differences_at(&mutants), "the walks leave the implementations at each mutant");
}

fn mode() -> Mode {
  if cached_walks::is_requested() {
    Mode::Cache
  } else {
    Mode::Live
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn setup_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn setup_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn setup_drop_matches_the_cached_walks() {
  matches_the_spec(Mode::Cache);
}

#[test]
fn setup_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(Mode::Cache);
}
