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

//! Replays `crates/actor/kernel/specs/boundary/system_extensions_drop_boundary.qnt` against real systems
//! with extensions that panic as they are dropped (#4019).

mod support {
  mod bystander;
  mod panicking_extension;
  mod replay_trail;
  mod system_extensions_stage;

  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use system_extensions_stage::{Adapter, Phase, Stage};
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

use support::{differences_after, Adapter, Compared, Differences, Fields, Phase, Stage, Trail};

const SPEC: &str = "../kernel/specs/boundary/system_extensions_drop_boundary.qnt";
const MAIN: &str = "system_extensions_drop_boundary";
const SEED: &str = "0x4019";
/// Enough walks for several extensions to go at every end, with and without an adapter, and behind the
/// end of the system.
const WALKS: (usize, usize) = (400, 8);
/// Enough walks for a broken model to show itself at each of its ends.
const WALKS_OF_MUTANT: (usize, usize) = (60, 6);

/// What the owner of the system has seen so far. The fields have the names of the model.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: Phase,
  dropped: BTreeSet<usize>,
  adapter: Adapter,
  behind_adapter: BTreeSet<usize>,
  under_lock: BTreeSet<usize>,
  caller_panics: usize,
  own_panics: usize,
  others_run: bool,
}

impl Observed {
  fn of(stage: &mut Stage) -> Self {
    Self {
      phase: stage.phase(),
      dropped: stage.dropped(),
      adapter: stage.adapter(),
      behind_adapter: stage.behind_adapter(),
      under_lock: stage.under_lock(),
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
      ("adapter", format!("{:?}", self.adapter)),
      ("behindAdapter", format!("{:?}", self.behind_adapter)),
      ("underLock", format!("{:?}", self.under_lock)),
      ("callerPanics", self.caller_panics.to_string()),
      ("ownPanics", self.own_panics.to_string()),
      ("othersRun", self.others_run.to_string()),
    ]
  }
}

/// The actions that a replay has taken, with what was there for the last one.
type Taken = BTreeSet<String>;

struct ExtensionsDriver {
  stage: Option<Stage>,
  observed: Option<Observed>,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

impl ExtensionsDriver {
  fn act(&mut self, action: &str, step: &dyn StepView) -> QuintResult<String> {
    if action == "init" {
      let platform = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites());
      self.stage = Some(Stage::new(platform));
      return Ok(action.to_string());
    }
    let stage = self.stage.as_mut().expect("the walk has begun");
    match action {
      | "start" => stage.start(),
      | "register" => stage.register(false),
      | "refuse" | "mutantRefusedFailsCaller" | "mutantRefusedUnderLock" => stage.register(true),
      | "adapt" => stage.adapt(),
      | "terminate" => stage.terminate(),
      | "finish" => {
        let end = picked_end(step)?;
        let held = if stage.held() > 1 { "several" } else { "at most one" };
        let taken = format!("finish {end:?} from {:?} with {:?}: {held}", stage.phase(), stage.adapter());
        stage.end(end);
        return Ok(taken);
      },
      | "mutantSecondPanicAborts" | "mutantPanicLeavesRest" | "mutantAdapterGoesFirst" => {
        let end = picked_end(step)?;
        stage.end(end);
        return Ok(format!("{action} {end:?}"));
      },
      | "mutantPanicFailsOwner" => stage.end(Phase::Dropped),
      | "mutantDropHidesOwnPanic" => stage.end(Phase::Unwound),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(action.to_string())
  }
}

/// The end that the model has picked.
fn picked_end(step: &dyn StepView) -> QuintResult<Phase> {
  let end = step.nondet_pick("end").ok_or_else(|| io::Error::other("missing nondet pick `end`"))?;
  Ok(Phase::deserialize(end.clone())?)
}

impl ReplayDriver for ExtensionsDriver {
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

impl Driver for ExtensionsDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ExtensionsDriver> for Compared<Observed> {
  fn from_driver(driver: &ExtensionsDriver) -> QuintResult<Self> {
    let observed = driver.observed.clone().expect("the walk has begun");
    Ok(Self::observed(observed, &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, Taken) {
  let (trail, taken) = (Rc::default(), Rc::default());
  let driver = ExtensionsDriver { stage: None, observed: None, trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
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

fn matches_the_spec(mode: ReplayMode) {
  let (differences, taken) = replay(mode, "step", WALKS);
  assert_eq!(differences, Differences::new(), "the extensions go as {MAIN}.qnt says");
  let mut every = Taken::from(["init", "start", "register", "refuse", "adapt", "terminate", "rest"].map(String::from));
  for end in ["Dropped", "Unwound"] {
    for before in ["Running", "Ended"] {
      for adapter in ["Absent", "Present"] {
        every
          .extend(["several", "at most one"].map(|held| format!("finish {end} from {before} with {adapter}: {held}")));
      }
    }
  }
  assert_eq!(taken, every, "the walks drop several extensions at every end");
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

/// A broken model, what its broken action takes, and the fields that differ there.
type Mutant = (&'static str, &'static [&'static str], &'static [ExpectedDiff]);

const BOTH_ENDS: [&str; 2] = [" Dropped", " Unwound"];

const MUTANTS: [Mutant; 7] = [
  ("SecondPanicAborts", &BOTH_ENDS, &[("othersRun", "false", "true")]),
  ("PanicLeavesRest", &BOTH_ENDS, &[("dropped", "{1}", "{1, 2}")]),
  ("PanicFailsOwner", &[""], &[("callerPanics", "1", "0")]),
  ("DropHidesOwnPanic", &[""], &[("callerPanics", "1", "0"), ("ownPanics", "0", "1")]),
  ("AdapterGoesFirst", &BOTH_ENDS, &[("behindAdapter", "{1}", "{}")]),
  ("RefusedFailsCaller", &[""], &[("callerPanics", "1", "0")]),
  ("RefusedUnderLock", &[""], &[("underLock", "{1}", "{}")]),
];

fn rejects_each_mutant(mode: ReplayMode) {
  for (mutant, ends, expected) in MUTANTS {
    let action = format!("mutant{mutant}");
    let (differences, taken) = replay(mode, &format!("mutantStep{mutant}"), WALKS_OF_MUTANT);
    assert_eq!(differences, differences_after(&action, expected), "walks with {action}");
    let broken: Taken = taken.into_iter().filter(|taken| taken.starts_with(&action)).collect();
    assert_eq!(broken, ends.iter().map(|end| format!("{action}{end}")).collect(), "what the walks take for {action}");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_extensions_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_extensions_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn system_extensions_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn system_extensions_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
