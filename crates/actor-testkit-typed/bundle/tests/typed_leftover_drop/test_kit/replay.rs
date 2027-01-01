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

//! Replays `specs/boundary/behavior_test_kit_leftover_drop_boundary.qnt` against a real
//! `BehaviorTestKit`.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::rc::Rc;

use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use super::super::replay_trail::{differences_after, Compared, Differences, Fields, Trail};
use super::stage::{Place, Stage};

const SPEC: &str = "specs/boundary/behavior_test_kit_leftover_drop_boundary.qnt";
const MAIN: &str = "behavior_test_kit_leftover_drop_boundary";
const SEED: &str = "0x3948";
const WALKS: (usize, usize) = (500, 10);
/// Enough walks for each container to come first in one of them.
const WALKS_WITH_A_MUTANT: (usize, usize) = (100, 3);

/// The containers, with the names of the fields that count their dropped values.
const FIELDS: [(Place, &str); 14] = [
  (Place::Effects, "droppedEffects"),
  (Place::Inbox, "droppedInbox"),
  (Place::Unhandled, "droppedUnhandled"),
  (Place::ErasedUnhandled, "droppedErasedUnhandled"),
  (Place::Adapters, "droppedAdapters"),
  (Place::Timers, "droppedTimers"),
  (Place::Layers, "droppedLayers"),
  (Place::Children, "droppedChildren"),
  (Place::LogEntries, "droppedLogEntries"),
  (Place::TimerParts, "droppedTimerParts"),
  (Place::EffectParts, "droppedEffectParts"),
  (Place::ChildBehaviors, "droppedChildBehaviors"),
  (Place::KitBehaviors, "droppedKitBehaviors"),
  (Place::Tasks, "droppedTasks"),
];

/// The containers that a call empties while the kit is open.
const CLEARABLE: [(Place, &str); 5] = [
  (Place::Unhandled, "droppedUnhandled"),
  (Place::ErasedUnhandled, "droppedErasedUnhandled"),
  (Place::Timers, "droppedTimers"),
  (Place::Layers, "droppedLayers"),
  (Place::LogEntries, "droppedLogEntries"),
];

/// The state of the model. Of a container in `gone` both values were dropped, and of one in
/// `cut_short` only the first.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
  gone: BTreeSet<Place>,
  cut_short: BTreeSet<Place>,
  late_tasks: usize,
  escaped: usize,
  test_goes_on: bool,
}

/// What the test has seen of the kit so far.
#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Model")]
struct Observed {
  dropped: BTreeMap<Place, usize>,
  late_tasks: usize,
  escaped: usize,
  test_goes_on: bool,
}

/// Whether the test can go on with another kit.
pub(super) fn another_kit_runs() -> bool {
  let mut other = BehaviorTestKit::new(Behaviors::receive(|ctx: &mut dyn ActorContext<u8>, message| {
    ctx.self_ref().tell(message + 1);
    Behaviors::same()
  }));
  other.run(1);
  other.self_inbox().receive_message() == 2
}

/// How many values each container has dropped, as `count` tells.
fn dropped(count: impl Fn(Place) -> usize) -> BTreeMap<Place, usize> {
  FIELDS.into_iter().map(|(place, _)| (place, count(place))).collect()
}

impl From<Model> for Observed {
  fn from(model: Model) -> Self {
    let count = |place| 2 * usize::from(model.gone.contains(&place)) + usize::from(model.cut_short.contains(&place));
    Self {
      dropped: dropped(count),
      late_tasks: model.late_tasks,
      escaped: model.escaped,
      test_goes_on: model.test_goes_on,
    }
  }
}

impl Observed {
  fn of(stage: &Stage) -> Self {
    Self {
      dropped: dropped(|place| stage.dropped(place)),
      late_tasks: stage.dropped_late(),
      escaped: stage.escaped(),
      test_goes_on: another_kit_runs(),
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let dropped = FIELDS.into_iter().map(|(place, name)| (name, self.dropped[&place].to_string()));
    dropped
      .chain([
        ("lateTasks", self.late_tasks.to_string()),
        ("escaped", self.escaped.to_string()),
        ("testGoesOn", self.test_goes_on.to_string()),
      ])
      .collect()
  }
}

/// The containers that a walk emptied, each with the call that did so.
type Taken = BTreeSet<(&'static str, Place)>;

struct KitDriver {
  stage: Option<Stage>,
  held: BTreeSet<Place>,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

impl KitDriver {
  fn stage(&mut self) -> &mut Stage {
    self.stage.as_mut().expect("the walk has made the kit")
  }

  fn close(&mut self) {
    self.stage().close();
    self.end("close");
  }

  fn unwind(&mut self) {
    self.stage().fail();
    self.end("unwind");
  }

  fn end(&mut self, call: &'static str) {
    self.taken.borrow_mut().extend(self.held.iter().map(|place| (call, *place)));
    self.held.clear();
  }

  fn forget(&mut self, place: Place) {
    self.stage().forget(place);
    self.taken.borrow_mut().insert(("forget", place));
    self.held.remove(&place);
  }

  /// The only container that the walk has filled.
  fn only_held(&self) -> QuintResult<Place> {
    let place = self.held.first().ok_or_else(|| io::Error::other("the mutant comes before every container"))?;
    Ok(*place)
  }
}

/// The container that the model has picked.
fn picked_place(step: &dyn StepView) -> QuintResult<Place> {
  let place = step.nondet_pick("place").ok_or_else(|| io::Error::other("missing nondet pick `place`"))?;
  Ok(Place::deserialize(place.clone())?)
}

impl ReplayDriver for KitDriver {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => {
        self.held.clear();
        self.stage = Some(Stage::new());
      },
      | "hold" | "holdFirst" => {
        let place = picked_place(step)?;
        self.held.insert(place);
        self.stage().hold(place);
      },
      | "forget" => self.forget(picked_place(step)?),
      | "mutantForgetAborts" | "mutantForgetLeavesRest" | "mutantForgetPanics" => self.forget(self.only_held()?),
      | "close" | "mutantCloseAborts" | "mutantCloseLeavesRest" | "mutantClosePanics" | "mutantLateTaskStays" => {
        self.close();
      },
      | "unwind" | "mutantUnwindAborts" => self.unwind(),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for KitDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<KitDriver> for Compared<Observed> {
  fn from_driver(driver: &KitDriver) -> QuintResult<Self> {
    let stage = driver.stage.as_ref().expect("the walk has made the kit");
    Ok(Self::observed(Observed::of(stage), &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, Taken) {
  let (trail, taken) = (Rc::default(), Rc::default());
  let driver = KitDriver { stage: None, held: BTreeSet::new(), trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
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

fn every(call: &'static str, places: &[(Place, &str)]) -> Taken {
  places.iter().map(|(place, _)| (call, *place)).collect()
}

fn matches_the_spec(mode: ReplayMode) {
  let (differences, taken) = replay(mode, "step", WALKS);
  assert_eq!(differences, Differences::new(), "the kit follows {MAIN}.qnt");
  let mut all = every("close", &FIELDS);
  all.extend(every("unwind", &FIELDS));
  all.extend(every("forget", &CLEARABLE));
  assert_eq!(taken, all, "the walks end the kit with every container, and empty each one that a call empties");
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

/// Every walk leaves the model after the mutant, and only in one of the fields of `expected`. Each
/// of them is the only one that differs in some walk. The walks take `taken`.
fn rejects(mode: ReplayMode, mutant: &str, expected: &[ExpectedDiff], taken: &Taken) {
  let (differences, found) = replay(mode, &format!("mutantStep{mutant}"), WALKS_WITH_A_MUTANT);
  let action = format!("mutant{mutant}");
  let expected: Differences = expected.iter().flat_map(|field| differences_after(&action, &[*field])).collect();
  assert_eq!(differences, expected, "walks with mutant{mutant}");
  assert_eq!(found, *taken, "the containers that walks with mutant{mutant} empty");
}

fn rejects_each_mutant(mode: ReplayMode) {
  let ended = [("testGoesOn", "false", "true")];
  let panicked = [("escaped", "1", "0")];
  let left = FIELDS.map(|(_, field)| (field, "1", "2"));
  let left_by_a_call = CLEARABLE.map(|(_, field)| (field, "1", "2"));

  let closed = every("close", &FIELDS);
  rejects(mode, "CloseAborts", &ended, &closed);
  rejects(mode, "CloseLeavesRest", &left, &closed);
  rejects(mode, "ClosePanics", &panicked, &closed);
  rejects(mode, "UnwindAborts", &ended, &every("unwind", &FIELDS));
  rejects(mode, "LateTaskStays", &[("lateTasks", "0", "1")], &Taken::from([("close", Place::Tasks)]));

  let forgotten = every("forget", &CLEARABLE);
  rejects(mode, "ForgetAborts", &ended, &forgotten);
  rejects(mode, "ForgetLeavesRest", &left_by_a_call, &forgotten);
  rejects(mode, "ForgetPanics", &panicked, &forgotten);
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn behavior_test_kit_leftover_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn behavior_test_kit_leftover_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn behavior_test_kit_leftover_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn behavior_test_kit_leftover_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
