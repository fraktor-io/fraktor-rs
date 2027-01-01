// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of `typed_multi_map_contract.qnt` on a real
//! [`TypedMultiMap`]. After each step it compares the map that the operation
//! gave, what `get` answers for each key, and the map that the operation was
//! called on.
//!
//! The negative controls are four runs whose last step breaks a rule of
//! Pekko's `TypedMultiMap`.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  io, mem,
  rc::Rc,
};

// Link the execution host: the map keeps the panic of each drop inside.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::collections::typed_multi_map::{TypeFunction, TypedMultiMap};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/interface/typed_multi_map_contract.qnt";
/// The runs that a real map follows, and the number of their states.
const RUNS: (&str, usize) = ("(sameKey|multipleKeys|valueFromAllKeys|allValuesOfAKey|keyWithoutAValue|concat)Test", 34);
/// The runs that break a rule in their last step, and the number of their states.
const BROKEN_RUNS: (&str, usize) = ("mutant.*Test", 13);
/// The keys of the spec.
const KEYS: [i64; 2] = [1, 2];

/// Every key has values of type `i64`.
struct Numbers;

impl TypeFunction<i64> for Numbers {
  type Value = i64;
}

type Map = TypedMultiMap<i64, Numbers>;

/// The keys of a map with their values.
type Entries = BTreeMap<i64, BTreeSet<i64>>;

/// The entry of a key in the spec.
#[derive(Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Entry {
  Absent,
  Present(BTreeSet<i64>),
}

fn present(entries: BTreeMap<i64, Entry>) -> Entries {
  let values = |(key, entry)| match entry {
    | Entry::Absent => None,
    | Entry::Present(values) => Some((key, values)),
  };
  entries.into_iter().filter_map(values).collect()
}

fn entries_of(map: &Map) -> Entries {
  map.key_set().map(|key| (*key, map.get(key).copied().collect())).collect()
}

/// The state of the spec.
#[derive(Deserialize)]
struct Modelled {
  before: BTreeMap<i64, Entry>,
  held: BTreeMap<i64, Entry>,
}

#[derive(Debug, Deserialize)]
#[serde(from = "Modelled")]
struct Observed {
  before: Entries,
  held: Entries,
  values: [BTreeSet<i64>; 2],
}

impl From<Modelled> for Observed {
  fn from(Modelled { before, held }: Modelled) -> Self {
    let held = present(held);
    let values = KEYS.map(|key| held.get(&key).cloned().unwrap_or_default());
    Self { before: present(before), held, values }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("before", format!("{:?}", self.before)),
      ("held", format!("{:?}", self.held)),
      ("values", format!("{:?}", self.values)),
    ]
  }
}

fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> Result<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

/// Returns the map that the operation of `step` gives for `map`.
fn called_on(map: &Map, step: &dyn StepView) -> Result<Map> {
  let key = || pick::<i64>(step, "key");
  let value = || pick::<i64>(step, "value");
  Ok(match step.action_taken() {
    | "Inserted" => map.inserted(&key()?, value()?),
    | "Removed" => map.removed(&key()?, &value()?),
    | "ValueRemoved" => map.value_removed(&value()?),
    | "KeyRemoved" => map.key_removed(&key()?),
    | "SetAll" => map.set_all(&key()?, pick::<BTreeSet<i64>>(step, "values")?),
    | "Concat" => {
      let other = present(pick(step, "other")?);
      map.concat(&other.into_iter().fold(Map::empty(), |other, (key, values)| other.set_all(&key, values)))
    },
    | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
  })
}

#[derive(Default)]
struct Replay {
  before: Map,
  held: Map,
  trail: Rc<RefCell<Trail>>,
}

impl ReplayDriver for Replay {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action == "Init" {
      self.trail.borrow_mut().begin("init");
      (self.before, self.held) = Default::default();
    } else if self.trail.borrow_mut().begin(action) {
      let given = called_on(&self.held, step)?;
      self.before = mem::replace(&mut self.held, given);
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let observed = Observed {
      before: entries_of(&self.before),
      held: entries_of(&self.held),
      values: KEYS.map(|key| self.held.get(&key).copied().collect()),
    };
    Ok(Compared::observed(observed, &self.trail))
  }
}

impl State<Replay> for Compared<Observed> {
  fn from_driver(driver: &Replay) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for Replay {
  type State = Compared<Observed>;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays `runs` to their end, and returns where the real maps leave them.
fn replay((runs, states): (&str, usize), mode: ReplayMode) -> Differences {
  let driver = Replay::default();
  let trail = Rc::clone(&driver.trail);
  let config = TestRunner {
    test_name: format!("typed_multi_map {runs}"),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: None,
      test: runs.to_owned(),
      max_samples: Some(1),
      seed: "0x7a11".to_owned(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{runs} was not replayed to its end: {error:#}"));
  let (taken, differences) = trail.borrow().outcome();
  assert_eq!(taken, states, "every state of {runs} is replayed");
  differences
}

fn assert_follows_the_model(mode: ReplayMode) {
  let differences = replay(RUNS, mode);
  assert_eq!(differences, Differences::new(), "the real map left the model");
}

fn assert_rejects_each_broken_run(mode: ReplayMode) {
  let expected = [
    // An insertion replaces the values of the key.
    differences_after(
      "Inserted",
      &[("held", "{1: {43}}", "{1: {42, 43}}"), ("values", "[{43}, {}]", "[{42, 43}, {}]")],
    ),
    // `removed` keeps a key without its last value.
    differences_after("Removed", &[("held", "{1: {}}", "{}")]),
    // `valueRemoved` keeps a key without its last value.
    differences_after("ValueRemoved", &[("held", "{1: {}, 2: {43}}", "{2: {43}}")]),
    // `++` merges the values of a key that is in both maps.
    differences_after("Concat", &[("held", "{1: {42, 43}}", "{1: {43}}"), ("values", "[{42, 43}, {}]", "[{43}, {}]")]),
  ];
  let expected: Differences = expected.into_iter().flatten().collect();
  let differences = replay(BROKEN_RUNS, mode);
  assert_eq!(differences, expected, "the action, the field and both values");
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_multi_map_follows_the_model() {
  assert_follows_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_multi_map_rejects_each_broken_run() {
  assert_rejects_each_broken_run(mode_of_the_run());
}

#[test]
fn typed_multi_map_follows_the_cached_runs() {
  assert_follows_the_model(ReplayMode::Cache);
}

#[test]
fn typed_multi_map_rejects_each_cached_broken_run() {
  assert_rejects_each_broken_run(ReplayMode::Cache);
}
