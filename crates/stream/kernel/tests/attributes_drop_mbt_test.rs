// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `crates/actor/kernel/specs/boundary/named_values_drop_boundary.qnt` on real attributes of a
//! stream, whose list keeps every attribute (#4028).

mod support {
  mod named_values;

  pub(super) use named_values::{
    chosen, differences_at, every_way, Differences, Held, Log, Name, Observed, Table, Values, Walks,
  };
}

use std::any::Any;

// Links the execution host.
use fraktor_actor as _;
use fraktor_stream_kernel::kernel::attributes::{Attribute, Attributes};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};

use support::{chosen, differences_at, every_way, Differences, Held, Log, Name, Observed, Table, Values, Walks};

/// An attribute with a value of the user. The attributes name the last `MANDATORY` one in a map as well.
#[derive(Debug)]
struct Kept<const MANDATORY: bool> {
  held: Held,
}

impl<const MANDATORY: bool> Attribute for Kept<MANDATORY> {
  fn as_any(&self) -> &dyn Any {
    Held::stay(&self.held);
    self
  }

  fn is_mandatory(&self) -> bool {
    MANDATORY
  }
}

/// One name stands for the attributes of a plain type, and the other for those of a mandatory type.
impl Table for Attributes {
  fn make() -> Self {
    Self::none()
  }

  fn give(self, name: Name, values: &mut Values) -> Self {
    let held = values.next();
    match name {
      | Name::One => self.and_attribute(Kept::<false> { held }),
      | Name::Other => self.and_attribute(Kept::<true> { held }),
    }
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
  let log = replay::<Attributes>(mode, "stepOfAllStay", 7);
  assert_eq!(log.differences, Differences::new(), "the attributes go as {MAIN}.qnt says");
  assert_eq!(log.taken, every_way("makeAllStay", &[0]), "what the walks do with the attributes");
}

fn rejects_each_mutant(mode: ReplayMode) {
  let mutants = ["mutantSecondPanicAborts", "mutantPanicLeavesRest", "mutantDropHidesOwnPanic"];
  let log = replay::<Attributes>(mode, "mutantStepOfAllStay", 6);
  assert_eq!(log.differences, differences_at(&mutants), "the walks leave the attributes at each mutant");
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn attributes_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn attributes_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn attributes_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn attributes_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
