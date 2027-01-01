// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `crates/actor/kernel/specs/boundary/actor_system_setup_drop_boundary.qnt` against real sets
//! of setups and real systems (#4018).

mod support {
  mod bystander;
  mod panicking_setup;
  mod replay_trail;
  mod setup_stage;

  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use setup_stage::{End, Join, Kind, Stage};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, End, Fields, Join, Kind, Stage, Trail};

const SPEC: &str = "../kernel/specs/boundary/actor_system_setup_drop_boundary.qnt";
const MAIN: &str = "actor_system_setup_drop_boundary";
const SEED: &str = "0x4119";
/// Enough walks for every setup to replace another one, and for every end to drop several setups.
const WALKS: (usize, usize) = (220, 8);
/// Enough walks for a broken model to show itself for every type and every end.
const WALKS_OF_MUTANT: (usize, usize) = (40, 4);

/// What the owner of the set has seen so far. The fields have the names of the model.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  held: BTreeSet<Kind>,
  copy: BTreeSet<Kind>,
  dropped: usize,
  caller_panics: usize,
  own_panics: usize,
  others_run: bool,
}

impl Observed {
  fn of(stage: &mut Stage) -> Self {
    Self {
      held: stage.held(),
      copy: stage.copied(),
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
      ("held", format!("{:?}", self.held)),
      ("copy", format!("{:?}", self.copy)),
      ("dropped", self.dropped.to_string()),
      ("callerPanics", self.caller_panics.to_string()),
      ("ownPanics", self.own_panics.to_string()),
      ("othersRun", self.others_run.to_string()),
    ]
  }
}

/// The actions that a replay has taken, with what the model has picked for each.
type Taken = BTreeSet<String>;

struct SetDriver {
  stage: Option<Stage>,
  observed: Option<Observed>,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

impl SetDriver {
  fn act(&mut self, action: &str, step: &dyn StepView) -> QuintResult<String> {
    if action == "init" {
      self.stage = Some(Stage::new(ActorSystemSetup::empty()));
      return Ok(action.to_string());
    }
    let stage = self.stage.as_mut().expect("the walk has begun");
    match action {
      | "takeCopy" => stage.take_copy(),
      | "dropCopy" => stage.drop_copy(),
      | "start" | "startWithTwo" => stage.start(),
      | "mutantDropHidesOwnPanic" => stage.end(End::Unwound),
      | "rest" => {},
      | "add"
      | "addFresh"
      | "addFirst"
      | "mutantReplacedPanicEscapes"
      | "mutantRuntimePanicEscapes"
      | "mutantCopyLosesSetup" => {
        let kind = picked(step, "kind")?;
        stage.add(kind);
        return Ok(format!("{action} {kind:?}"));
      },
      | "fromSetups" | "setupAnd" => {
        let kind = picked(step, "kind")?;
        if action == "setupAnd" {
          stage.make_with_and(kind);
        } else {
          stage.make_from_setups(kind);
        }
        return Ok(format!("{action} {kind:?}"));
      },
      | "failToJoin" => {
        let (join, dropped): (Join, _) = (picked(step, "join")?, stage.dropped());
        stage.fail_to_join(join);
        let others = stage.dropped() - dropped - 1;
        return Ok(format!("failToJoin {join:?}: {} more", if others > 1 { "several" } else { "at most one" }));
      },
      | "mutantInputPanicAborts" | "mutantFailureLeavesInputs" | "mutantDropHidesFailure" => {
        let join: Join = picked(step, "join")?;
        stage.fail_to_join(join);
        return Ok(format!("{action} {join:?}"));
      },
      | "replace" => {
        let (kind, held, dropped): (Kind, _, _) = (picked(step, "kind")?, stage.held(), stage.dropped());
        stage.add(kind);
        let other = if held.contains(&kind) { "its type" } else { "another type" };
        let owner = if stage.dropped() > dropped { "the set alone" } else { "the copy too" };
        return Ok(format!("replace {kind:?}: {other}, {owner}"));
      },
      | "finish" => {
        let (end, dropped): (End, _) = (picked(step, "end")?, stage.dropped());
        stage.end(end);
        let drops = if stage.dropped() > dropped + 1 { "several" } else { "at most one" };
        return Ok(format!("finish {end:?}: {drops}"));
      },
      | "mutantSecondPanicAborts" | "mutantPanicLeavesRest" => {
        let end = picked(step, "end")?;
        stage.end(end);
        return Ok(format!("{action} {end:?}"));
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(action.to_string())
  }
}

/// What the model has picked for `name`.
fn picked<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for SetDriver {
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

impl Driver for SetDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<SetDriver> for Compared<Observed> {
  fn from_driver(driver: &SetDriver) -> QuintResult<Self> {
    let observed = driver.observed.clone().expect("the walk has begun");
    Ok(Self::observed(observed, &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, Taken) {
  let (trail, taken) = (Rc::default(), Rc::default());
  let driver = SetDriver { stage: None, observed: None, trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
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

const KINDS: [&str; 4] = ["First", "Second", "OneRuntime", "OtherRuntime"];
const ENDS: [&str; 4] = ["Unused", "Unwound", "Refused", "SystemGone"];
const JOINS: [&str; 6] = ["WithSetup", "HeadOfThree", "MiddleOfThree", "TailOfThree", "LeftOfAnd", "RightOfAnd"];

fn matches_the_spec(mode: ReplayMode) {
  let (differences, taken) = replay(mode, "step", WALKS);
  assert_eq!(differences, Differences::new(), "the setups go as {MAIN}.qnt says");
  let mut every = each("add", &KINDS);
  every.extend(each("fromSetups", &KINDS));
  every.extend(each("setupAnd", &KINDS));
  every.extend(
    ["WithSetup", "HeadOfThree", "MiddleOfThree", "TailOfThree"].map(|join| format!("failToJoin {join}: several more")),
  );
  every.extend(["WithSetup", "LeftOfAnd", "RightOfAnd"].map(|join| format!("failToJoin {join}: at most one more")));
  for owner in ["the set alone", "the copy too"] {
    every.extend(KINDS.map(|kind| format!("replace {kind}: its type, {owner}")));
    every.extend(["OneRuntime", "OtherRuntime"].map(|kind| format!("replace {kind}: another type, {owner}")));
  }
  for drops in ["several", "at most one"] {
    every.extend(ENDS.map(|end| format!("finish {end}: {drops}")));
  }
  every.extend(["init", "takeCopy", "dropCopy", "start", "rest"].map(String::from));
  assert_eq!(
    taken, every,
    "the walks replace every setup, let one fail at every place, and drop several setups in every way"
  );
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

/// A broken model, what it picks at its broken action, and for each way in which its walks leave
/// the model all the fields that differ there.
type Mutant = (&'static str, &'static [&'static str], &'static [&'static [ExpectedDiff]]);

const MUTANTS: [Mutant; 8] = [
  ("SecondPanicAborts", &ENDS, &[&[("othersRun", "false", "true")]]),
  ("PanicLeavesRest", &ENDS, &[&[("dropped", "1", "2")]]),
  (
    "ReplacedPanicEscapes",
    &KINDS,
    &[
      &[("held", "{}", "{First}"), ("dropped", "2", "1"), ("callerPanics", "1", "0")],
      &[("held", "{}", "{Second}"), ("dropped", "2", "1"), ("callerPanics", "1", "0")],
      &[("held", "{}", "{OneRuntime}"), ("dropped", "2", "1"), ("callerPanics", "1", "0")],
      &[("held", "{}", "{OtherRuntime}"), ("dropped", "2", "1"), ("callerPanics", "1", "0")],
    ],
  ),
  (
    "RuntimePanicEscapes",
    &["OneRuntime", "OtherRuntime"],
    &[
      &[("held", "{}", "{OneRuntime}"), ("dropped", "2", "1"), ("callerPanics", "1", "0")],
      &[("held", "{}", "{OtherRuntime}"), ("dropped", "2", "1"), ("callerPanics", "1", "0")],
    ],
  ),
  ("CopyLosesSetup", &KINDS, &[&[("dropped", "1", "0")]]),
  ("InputPanicAborts", &JOINS, &[&[("othersRun", "false", "true")]]),
  ("FailureLeavesInputs", &JOINS, &[&[("dropped", "1", "2")], &[("dropped", "1", "3")]]),
  ("DropHidesFailure", &JOINS, &[&[("callerPanics", "1", "0"), ("ownPanics", "0", "1")]]),
];

fn rejects(mode: ReplayMode, mutant: &str, expected_taken: &Taken, expected: &[&[ExpectedDiff]]) {
  let action = format!("mutant{mutant}");
  let (differences, taken) = replay(mode, &format!("mutantStep{mutant}"), WALKS_OF_MUTANT);
  let expected: Differences = expected.iter().flat_map(|found| differences_after(&action, found)).collect();
  assert_eq!(differences, expected, "walks with {action}");
  let broken: Taken = taken.into_iter().filter(|taken| taken.starts_with(&action)).collect();
  assert_eq!(&broken, expected_taken, "what the walks pick for {action}");
}

fn rejects_each_mutant(mode: ReplayMode) {
  for (mutant, picks, expected) in MUTANTS {
    rejects(mode, mutant, &each(&format!("mutant{mutant}"), picks), expected);
  }
  let own_panic = Taken::from(["mutantDropHidesOwnPanic".to_string()]);
  rejects(mode, "DropHidesOwnPanic", &own_panic, &[&[("callerPanics", "1", "0"), ("ownPanics", "0", "1")]]);
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_system_setup_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_system_setup_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn actor_system_setup_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn actor_system_setup_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
