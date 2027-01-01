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

//! Replays `crates/actor/kernel/specs/boundary/kernel_setup_fields_drop_boundary.qnt` against real
//! setups of the kernel and real systems (#4028).

mod support {
  mod bystander;
  mod panicking_value;
  mod replay_trail;
  mod setup_fields_stage;

  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use setup_fields_stage::{Call, Kind, Phase, Stage};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Call, Compared, Differences, Fields, Kind, Phase, Stage, Trail};

const SPEC: &str = "../kernel/specs/boundary/kernel_setup_fields_drop_boundary.qnt";
const MAIN: &str = "kernel_setup_fields_drop_boundary";
const SEED: &str = "0x4028";
/// Enough walks for every kind to come to every end, and together with the walks of a table for every
/// builder method to drop what it can.
const WALKS: (usize, usize) = (600, 8);
/// Enough walks for a broken model to show itself for every kind, every end and every builder method.
const WALKS_OF_MUTANT: (usize, usize) = (200, 5);

/// What the owner of the setup has seen so far. The fields have the names of the model.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: Phase,
  dropped: BTreeSet<usize>,
  caller_panics: usize,
  own_panics: usize,
  others_run: bool,
}

impl Observed {
  fn of(stage: &mut Stage) -> Self {
    Self {
      phase: stage.phase(),
      dropped: stage.dropped(),
      caller_panics: stage.caller_panics(),
      own_panics: stage.own_panics(),
      others_run: stage.others_run(),
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("phase", format!("{:?}", self.phase)),
      ("dropped", format!("{:?}", self.dropped)),
      ("callerPanics", self.caller_panics.to_string()),
      ("ownPanics", self.own_panics.to_string()),
      ("othersRun", self.others_run.to_string()),
    ]
  }
}

/// The actions that a replay has taken, with what the model has picked for each.
type Taken = BTreeSet<String>;

struct SetupDriver {
  stage: Option<Stage>,
  kind: Kind,
  observed: Option<Observed>,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

impl SetupDriver {
  fn act(&mut self, action: &str, step: &dyn StepView) -> QuintResult<String> {
    if action == "init" {
      let platform = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites());
      self.stage = Some(Stage::new(platform));
      return Ok(action.to_string());
    }
    let stage = self.stage.as_mut().expect("the walk has begun");
    let gone = stage.dropped().len();
    match action {
      | "make" | "makeTable" => {
        self.kind = if action == "make" { picked(step, "kind")? } else { Kind::DispatcherTable };
        stage.make(self.kind);
        Ok(format!("make {:?}", self.kind))
      },
      | "build" | "fill" | "replace" | "mutantReplacedPanicEscapes" | "mutantReplacedPairAborts" => {
        let call: Call = picked(step, "call")?;
        stage.call(call);
        let drops =
          if action == "replace" { format!(" drops {}", stage.dropped().len() - gone) } else { String::new() };
        Ok(format!("{action} {call:?}{drops}"))
      },
      | "start" | "startWithTwo" => {
        stage.start();
        Ok(format!("{action} {:?}", self.kind))
      },
      | "finish" => {
        let end: Phase = picked(step, "end")?;
        stage.end(end);
        let drops = if stage.dropped().len() > gone + 1 { "several" } else { "at most one" };
        Ok(format!("finish {:?} {end:?}: {drops}", self.kind))
      },
      | "mutantSecondPanicAborts" | "mutantPanicLeavesRest" => {
        let end: Phase = picked(step, "end")?;
        stage.end(end);
        Ok(format!("{action} {:?} {end:?}", self.kind))
      },
      | "mutantDropHidesOwnPanic" => {
        stage.end(Phase::Unwound);
        Ok(format!("{action} {:?}", self.kind))
      },
      | "rest" => Ok(action.to_string()),
      | other => Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
  }
}

/// What the model has picked for `name`.
fn picked<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for SetupDriver {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    let taken = self.act(action, step)?;
    self.taken.borrow_mut().insert(taken);
    self.observed = self.stage.as_mut().map(Observed::of);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SetupDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<SetupDriver> for Compared<Observed> {
  fn from_driver(driver: &SetupDriver) -> QuintResult<Self> {
    let observed = driver.observed.clone().expect("the walk has begun");
    Ok(Self::observed(observed, &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, Taken) {
  let (trail, taken) = (Rc::default(), Rc::default());
  let (kind, driver_trail) = (Kind::Bootstrap, Rc::clone(&trail));
  let driver = SetupDriver { stage: None, kind, observed: None, trail: driver_trail, taken: Rc::clone(&taken) };
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_string(),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let (_, differences) = trail.borrow().outcome();
  let taken = taken.borrow().clone();
  (differences, taken)
}

/// `action` with each of `picks`.
fn each(action: &str, picks: &[&str]) -> Taken {
  picks.iter().map(|pick| format!("{action} {pick}")).collect()
}

const KINDS: [&str; 6] = ["Bootstrap", "Prerequisites", "Serialization", "DispatcherTable", "Loggers", "RouterNames"];

/// Every end of every kind. No system starts with the names of the routers.
const ENDS: [&str; 17] = [
  "Bootstrap Unused",
  "Bootstrap Unwound",
  "Bootstrap SystemGone",
  "Prerequisites Unused",
  "Prerequisites Unwound",
  "Prerequisites SystemGone",
  "Serialization Unused",
  "Serialization Unwound",
  "Serialization SystemGone",
  "DispatcherTable Unused",
  "DispatcherTable Unwound",
  "DispatcherTable SystemGone",
  "Loggers Unused",
  "Loggers Unwound",
  "Loggers SystemGone",
  "RouterNames Unused",
  "RouterNames Unwound",
];

/// The builder methods that can drop one value.
const REPLACING: [&str; 12] = [
  "GiveContext",
  "GiveProvider",
  "SelectOtherProvider",
  "GiveLocks",
  "NameSerializer",
  "MergeLater",
  "RegisterExecutor",
  "InterceptPool",
  "InterceptCaller",
  "InterceptUnknown",
  "NameOneRouter",
  "NameOtherRouter",
];

fn matches_the_spec(mode: ReplayMode) {
  let (differences, mut taken) = replay(mode, "step", WALKS);
  assert_eq!(differences, Differences::new(), "the values go as {MAIN}.qnt says");
  let (differences, taken_by_table) = replay(mode, "stepOfTable", WALKS);
  assert_eq!(differences, Differences::new(), "the values of a table go as {MAIN}.qnt says");
  taken.extend(taken_by_table);
  let mut every = Taken::from(
    ["init", "rest", "build ListLoggers", "replace ListLoggers drops 2", "replace RegisterExecutor drops 2"]
      .map(String::from),
  );
  every.extend(each("make", &KINDS));
  every.extend(each("start", &KINDS[..5]));
  every.extend(REPLACING.map(|call| format!("replace {call} drops 1")));
  let always_drop = ["SelectOtherProvider", "InterceptUnknown"];
  every.extend(REPLACING.iter().filter(|call| !always_drop.contains(call)).map(|call| format!("build {call}")));
  for drops in ["several", "at most one"] {
    every.extend(ENDS.map(|end| format!("finish {end}: {drops}")));
  }
  assert_eq!(taken, every, "the walks call every builder method, and drop several values in every way");
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

/// A broken model, what it picks at its broken action, and for each way in which its walks leave
/// the model all the fields that differ there.
type Mutant = (&'static str, &'static [&'static str], &'static [&'static [ExpectedDiff]]);

const MUTANTS: [Mutant; 5] = [
  ("SecondPanicAborts", &ENDS, &[&[("othersRun", "false", "true")]]),
  ("PanicLeavesRest", &ENDS, &[&[("dropped", "{1}", "{1, 2}")]]),
  (
    "ReplacedPanicEscapes",
    &REPLACING,
    &[
      // The replaced value was the only one, so nothing is left to drop with the setup.
      &[("phase", "Unused", "Building"), ("callerPanics", "1", "0")],
      &[("phase", "Unused", "Building"), ("dropped", "{1, 2}", "{1}"), ("callerPanics", "1", "0")],
      &[("phase", "Unused", "Building"), ("dropped", "{1, 2}", "{2}"), ("callerPanics", "1", "0")],
      &[("phase", "Unused", "Building"), ("dropped", "{1, 2, 3}", "{1}"), ("callerPanics", "1", "0")],
      &[("phase", "Unused", "Building"), ("dropped", "{1, 2, 3}", "{2}"), ("callerPanics", "1", "0")],
      &[("phase", "Unused", "Building"), ("dropped", "{1, 2, 3}", "{3}"), ("callerPanics", "1", "0")],
      &[("phase", "Unused", "Building"), ("dropped", "{1, 2, 3, 4}", "{2}"), ("callerPanics", "1", "0")],
      &[("phase", "Unused", "Building"), ("dropped", "{1, 2, 3, 4}", "{3}"), ("callerPanics", "1", "0")],
    ],
  ),
  ("ReplacedPairAborts", &["ListLoggers", "RegisterExecutor"], &[&[("othersRun", "false", "true")]]),
  ("DropHidesOwnPanic", &KINDS, &[&[("callerPanics", "1", "0"), ("ownPanics", "0", "1")]]),
];

fn rejects_each_mutant(mode: ReplayMode) {
  for (mutant, picks, expected) in MUTANTS {
    let action = format!("mutant{mutant}");
    let (differences, taken) = replay(mode, &format!("mutantStep{mutant}"), WALKS_OF_MUTANT);
    let expected: Differences = expected.iter().flat_map(|found| differences_after(&action, found)).collect();
    assert_eq!(differences, expected, "walks with {action}");
    let broken: Taken = taken.into_iter().filter(|taken| taken.starts_with(&action)).collect();
    assert_eq!(broken, each(&action, picks), "what the walks pick for {action}");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn kernel_setup_fields_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn kernel_setup_fields_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn kernel_setup_fields_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn kernel_setup_fields_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
