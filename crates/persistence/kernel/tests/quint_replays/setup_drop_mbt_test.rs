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

//! Replays `crates/actor/kernel/specs/boundary/named_values_drop_boundary.qnt` on a real
//! `PersistenceSetup`, which holds a factory of the user for each durable state store (#4028).

use std::{convert::Infallible, future::Ready};

use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use fraktor_persistence_kernel::extension::{DurableStateStoreSettings, PersistenceSetup};
use fraktor_persistence_port::durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};

use crate::named_values::{
  chosen, differences_at, every_way, Differences, Held, Log, Name, Observed, Table, Values, Walks,
};

/// A store that nobody makes.
struct NoStore(Infallible);

impl DurableStateStorePort for NoStore {
  type DeleteFuture<'a> = Ready<Result<(), DurableStateError>>;
  type GetFuture<'a> = Ready<Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = Ready<Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, _: &'a str) -> Self::GetFuture<'a> {
    match self.0 {}
  }

  fn upsert_object(&self, _: DurableStateRecord) -> Self::UpsertFuture<'_> {
    match self.0 {}
  }

  fn delete_object<'a>(&'a self, _: &'a str, _: Option<u64>) -> Self::DeleteFuture<'a> {
    match self.0 {}
  }
}

/// A store has one factory, and a later one takes its place.
impl Table for PersistenceSetup {
  fn make() -> Self {
    Self::new()
  }

  fn give(self, name: Name, values: &mut Values) -> Self {
    let held = values.next();
    let create = move |_: &_, _: &str| -> Result<NoStore, ExtensionError> {
      Held::stay(&held);
      Err(ExtensionError::new("NoStore", "no store"))
    };
    self.with_durable_state_store(&format!("{name:?}"), DurableStateStoreSettings::new(create))
  }
}

const MAIN: &str = "named_values_drop_boundary";
const SPEC: &str = "../../actor/kernel/specs/boundary/named_values_drop_boundary.qnt";

/// Takes the steps of the walks on a real table.
struct TableDriver<T>(Walks<T>);

impl<T: Table> ReplayDriver for TableDriver<T> {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.0.take(step.action_taken(), chosen(step.nondet_pick("name")), chosen(step.nondet_pick("end")));
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.observed())
  }
}

impl<T: Table> Driver for TableDriver<T> {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl<T: Table> State<TableDriver<T>> for Observed {
  fn from_driver(driver: &TableDriver<T>) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn replay<T: Table>(mode: ReplayMode, step: &str, max_steps: usize) -> Log {
  let (walks, log) = Walks::<T>::new();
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
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, TableDriver(walks)),
    | ReplayMode::Live => run_test(TableDriver(walks), config),
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  log.take()
}

fn matches_the_spec(mode: ReplayMode) {
  let log = replay::<PersistenceSetup>(mode, "stepOfSingles", 7);
  assert_eq!(log.differences, Differences::new(), "the store factories go as {MAIN}.qnt says");
  assert_eq!(log.taken, every_way("makeSingles", &[0, 1]), "what the walks do with the store factories");
}

fn rejects_each_mutant(mode: ReplayMode) {
  let mutants =
    ["mutantSecondPanicAborts", "mutantPanicLeavesRest", "mutantDropHidesOwnPanic", "mutantTakenNameFailsCaller"];
  let log = replay::<PersistenceSetup>(mode, "mutantStepOfSingles", 6);
  assert_eq!(log.differences, differences_at(&mutants), "the walks leave the store factories at each mutant");
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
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
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn setup_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
