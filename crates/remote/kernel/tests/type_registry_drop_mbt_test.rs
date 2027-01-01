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

//! Replays `crates/actor/kernel/specs/boundary/named_values_drop_boundary.qnt` on the real registries of
//! the serialization, which hold functions of the user (#4028).

// Links the execution host.
extern crate fraktor_remote_testkit;

mod support {
  mod named_values;

  pub(super) use named_values::{
    chosen, differences_at, every_way, Differences, Held, Log, Name, Observed, Table, Values, Walks,
  };
}

use fraktor_remote_kernel::kernel::serialization::{
  protobuf::ProtobufTypeRegistry,
  remote_deployment::{ActorFactoryRegistry, RemoteDeploymentError},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};

use support::{chosen, differences_at, every_way, Differences, Held, Log, Name, Observed, Table, Values, Walks};

/// A message type brings the function that writes it and the one that parses it.
impl Table for ProtobufTypeRegistry {
  fn make() -> Self {
    Self::default()
  }

  fn give(self, name: Name, values: &mut Values) -> Self {
    let (writer, parser) = (values.next(), values.next());
    let write = move |_: &String| {
      Held::stay(&writer);
      Err("not written")
    };
    let parse = move |_: &[u8]| -> Result<String, &str> {
      Held::stay(&parser);
      Err("not parsed")
    };
    self.with_type(&format!("{name:?}"), &[], write, parse)
  }
}

/// A class has one factory, and the first one stays.
impl Table for ActorFactoryRegistry {
  fn make() -> Self {
    Self::new()
  }

  fn give(mut self, name: Name, values: &mut Values) -> Self {
    let class = format!("{name:?}");
    let is_taken = self.is_registered(&class);
    let held = values.next();
    let registered = self.register(class, move |_| {
      Held::stay(&held);
      None
    });
    assert_eq!(matches!(registered, Err(RemoteDeploymentError::AlreadyRegistered { .. })), is_taken);
    self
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
  let log = replay::<ProtobufTypeRegistry>(mode, "stepOfPairs", 7);
  assert_eq!(log.differences, Differences::new(), "the message types go as {MAIN}.qnt says");
  assert_eq!(log.taken, every_way("makePairs", &[0, 2]), "what the walks do with the message types");
  let log = replay::<ActorFactoryRegistry>(mode, "stepOfFirstComes", 7);
  assert_eq!(log.differences, Differences::new(), "the actor factories go as {MAIN}.qnt says");
  assert_eq!(log.taken, every_way("makeFirstComes", &[0, 1]), "what the walks do with the actor factories");
}

fn rejects_each_mutant(mode: ReplayMode) {
  let mutants = [
    "mutantSecondPanicAborts",
    "mutantPanicLeavesRest",
    "mutantDropHidesOwnPanic",
    "mutantTakenNameFailsCaller",
    "mutantReplacedPairAborts",
  ];
  let log = replay::<ProtobufTypeRegistry>(mode, "mutantStepOfPairs", 6);
  assert_eq!(log.differences, differences_at(&mutants), "the walks leave the message types at each mutant");
  let mutants =
    ["mutantSecondPanicAborts", "mutantPanicLeavesRest", "mutantDropHidesOwnPanic", "mutantTakenNameFailsCaller"];
  let log = replay::<ActorFactoryRegistry>(mode, "mutantStepOfFirstComes", 6);
  assert_eq!(log.differences, differences_at(&mutants), "the walks leave the actor factories at each mutant");
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn type_registry_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn type_registry_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn type_registry_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn type_registry_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
