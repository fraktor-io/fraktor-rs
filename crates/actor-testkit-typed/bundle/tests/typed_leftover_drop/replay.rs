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

//! Replays `crates/actor-typed/kernel/specs/boundary/typed_leftover_drop_boundary.qnt` against a
//! real typed actor, and to the actors of the typed kernel that keep messages of the user.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::rc::Rc;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use super::owners::Owners;
use super::replay_trail::{differences_after, Compared, Differences, Fields, Trail};
use super::stage::{Holder, Order, Stage};

const SPEC: &str = "../../actor-typed/kernel/specs/boundary/typed_leftover_drop_boundary.qnt";
const MAIN: &str = "typed_leftover_drop_boundary";
const SEED: &str = "0x3899";
const WALKS: (usize, usize) = (100, 8);
/// Enough walks for each owner to come first in one of them.
const WALKS_OF_ANY_OWNER: (usize, usize) = (100, 3);
const WALKS_OF_THE_TARGET: (usize, usize) = (5, 3);

/// The containers of the target, with the names of the fields that count their dropped values.
const OWN: [(Holder, &str); 4] = [
  (Holder::Mailbox, "droppedMailbox"),
  (Holder::Stash, "droppedStash"),
  (Holder::Adapters, "droppedAdapters"),
  (Holder::Timers, "droppedTimers"),
];

/// The containers of the other owners.
const APART: [(Holder, &str); 9] = [
  (Holder::Unconfirmed, "droppedUnconfirmed"),
  (Holder::Undelivered, "droppedUndelivered"),
  (Holder::Assigned, "droppedAssigned"),
  (Holder::Unassigned, "droppedUnassigned"),
  (Holder::Storing, "droppedStoring"),
  (Holder::Backoff, "droppedBackoff"),
  (Holder::Group, "droppedGroup"),
  (Holder::Effector, "droppedEffector"),
  (Holder::Guardian, "droppedGuardian"),
];

/// The state of the model. Of a container in `gone` both values were dropped, and of one in
/// `cut_short` only the first.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
  gone: BTreeSet<Holder>,
  cut_short: BTreeSet<Holder>,
  errors: usize,
  dead_letters: usize,
  post_stops: usize,
  parent_told: bool,
  told: BTreeSet<Holder>,
  others_run: bool,
}

/// What the system has shown of the actors so far.
#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Model")]
struct Observed {
  dropped: BTreeMap<Holder, usize>,
  errors: usize,
  dead_letters: usize,
  post_stops: usize,
  parent_told: bool,
  told: BTreeSet<Holder>,
  others_run: bool,
}

/// How many values each container has dropped, as `count` tells.
fn dropped(count: impl Fn(Holder) -> usize) -> BTreeMap<Holder, usize> {
  OWN.into_iter().chain(APART).map(|(holder, _)| (holder, count(holder))).collect()
}

impl From<Model> for Observed {
  fn from(model: Model) -> Self {
    let count = |holder| 2 * usize::from(model.gone.contains(&holder)) + usize::from(model.cut_short.contains(&holder));
    Self {
      dropped: dropped(count),
      errors: model.errors,
      dead_letters: model.dead_letters,
      post_stops: model.post_stops,
      parent_told: model.parent_told,
      told: model.told,
      others_run: model.others_run,
    }
  }
}

impl Observed {
  fn of(stage: &Stage) -> Self {
    Self {
      dropped: dropped(|holder| stage.dropped(holder)),
      errors: stage.errors(),
      dead_letters: stage.dead_letters(),
      post_stops: stage.post_stops(),
      parent_told: stage.parent_is_told(),
      told: stage.told(),
      others_run: stage.others_run(),
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let dropped = OWN.into_iter().chain(APART).map(|(holder, name)| (name, self.dropped[&holder].to_string()));
    dropped
      .chain([
        ("errors", self.errors.to_string()),
        ("deadLetters", self.dead_letters.to_string()),
        ("postStops", self.post_stops.to_string()),
        ("parentTold", self.parent_told.to_string()),
        ("told", format!("{:?}", self.told)),
        ("othersRun", self.others_run.to_string()),
      ])
      .collect()
  }
}

/// The containers with values at the end of their actors, and whether a walk cleared the buffer.
type Taken = BTreeSet<(&'static str, Option<Holder>)>;

struct StageDriver {
  stage: Option<Stage>,
  held: BTreeSet<Holder>,
  /// The other owner that has started last.
  latest: Option<Holder>,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

impl StageDriver {
  fn order(&self, order: Order) {
    let stage = self.stage.as_ref().expect("the walk has started the actor");
    let actor: &ActorRef<Order> = &stage.parent;
    actor.tell(order);
    stage.run();
  }

  fn owners(&mut self) -> &mut Owners {
    &mut self.stage.as_mut().expect("the walk has started the actor").owners
  }

  fn end_owner(&mut self, holder: Holder) {
    self.owners().end(holder);
    self.taken.borrow_mut().insert(("endOwner", Some(holder)));
  }
}

/// The container that the model has picked.
fn picked_holder(step: &dyn StepView) -> QuintResult<Holder> {
  let holder = step.nondet_pick("holder").ok_or_else(|| io::Error::other("missing nondet pick `holder`"))?;
  Ok(Holder::deserialize(holder.clone())?)
}

impl ReplayDriver for StageDriver {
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
        let holder = picked_holder(step)?;
        self.held.insert(holder);
        self.order(Order::Hold(holder));
      },
      | "startOwner" | "startFirst" => {
        let holder = picked_holder(step)?;
        self.latest = Some(holder);
        self.owners().hold(holder);
      },
      | "endOwner" => self.end_owner(picked_holder(step)?),
      | "mutantOwnerAborts" | "mutantOwnerLeavesRest" | "mutantOwnerPublishesError" => {
        let holder = self.latest.ok_or_else(|| io::Error::other("the mutant comes before every owner"))?;
        self.end_owner(holder);
      },
      | "clear" | "mutantClearFailsActor" => {
        self.held.remove(&Holder::Stash);
        self.order(Order::Clear);
        self.taken.borrow_mut().insert(("clear", None));
      },
      | "end"
      | "mutantSecondPanicAborts"
      | "mutantPanicLeavesRest"
      | "mutantHandOverGoesOn"
      | "mutantEveryPanicIsAnError"
      | "mutantTimersReplacePostStop" => {
        self.order(Order::End);
        self.taken.borrow_mut().extend(self.held.iter().map(|holder| ("end", Some(*holder))));
      },
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for StageDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<StageDriver> for Compared<Observed> {
  fn from_driver(driver: &StageDriver) -> QuintResult<Self> {
    let stage = driver.stage.as_ref().expect("the walk has started the actor");
    Ok(Self::observed(Observed::of(stage), &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, Taken) {
  let (trail, taken) = (Rc::default(), Rc::default());
  let driver = StageDriver {
    stage: None,
    held: BTreeSet::new(),
    latest: None,
    trail: Rc::clone(&trail),
    taken: Rc::clone(&taken),
  };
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

/// The ends of the other owners.
fn every_owner() -> Taken {
  APART.map(|(holder, _)| ("endOwner", Some(holder))).into()
}

fn matches_the_spec(mode: ReplayMode) {
  let (differences, taken) = replay(mode, "step", WALKS);
  assert_eq!(differences, Differences::new(), "the end of each typed actor follows {MAIN}.qnt");
  let mut every = every_owner();
  every.extend(OWN.map(|(holder, _)| ("end", Some(holder))));
  every.insert(("clear", None));
  assert_eq!(taken, every, "the walks end with every container, and clear the buffer");
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

const MUTANTS_OF_THE_TARGET: [(&str, &[ExpectedDiff]); 6] = [
  ("SecondPanicAborts", &[("parentTold", "false", "true"), ("othersRun", "false", "true")]),
  ("PanicLeavesRest", &[("droppedAdapters", "1", "2")]),
  ("HandOverGoesOn", &[("deadLetters", "2", "1")]),
  ("EveryPanicIsAnError", &[("errors", "2", "0")]),
  ("TimersReplacePostStop", &[("errors", "1", "0"), ("postStops", "0", "1")]),
  ("ClearFailsActor", &[("errors", "1", "0"), ("postStops", "1", "0"), ("parentTold", "true", "false")]),
];

/// The ways in which a walk may leave a broken model. Each is every field that differs then, with its
/// value in the model and its value in the system.
type Ways<'a> = &'a [&'a [(&'static str, &'a str, &'a str)]];

/// Every walk leaves the model after the mutant, and only in one of the ways of `found`. Returns what
/// the walks took.
fn rejects(mode: ReplayMode, mutant: &str, walks: (usize, usize), found: Ways<'_>) -> Taken {
  let (differences, taken) = replay(mode, &format!("mutantStep{mutant}"), walks);
  let action = format!("mutant{mutant}");
  let expected: Differences = found.iter().flat_map(|found| differences_after(&action, found)).collect();
  assert_eq!(differences, expected, "walks with mutant{mutant}");
  taken
}

fn rejects_each_mutant(mode: ReplayMode) {
  for (mutant, expected) in MUTANTS_OF_THE_TARGET {
    rejects(mode, mutant, WALKS_OF_THE_TARGET, &[expected]);
  }

  let told = APART.map(|(holder, _)| format!("{{{holder:?}}}"));
  // Each walk ends one owner, and shows the fields of that owner alone.
  let aborted: Vec<_> =
    told.iter().map(|told| [("told", "{}", told.as_str()), ("othersRun", "false", "true")]).collect();
  let aborted: Vec<_> = aborted.iter().map(|found| &found[..]).collect();
  let left = APART.map(|(_, field)| [(field, "1", "2")]);
  let left: Vec<_> = left.iter().map(|found| &found[..]).collect();
  for (mutant, found) in
    [("OwnerAborts", &*aborted), ("OwnerLeavesRest", &*left), ("OwnerPublishesError", &[&[("errors", "1", "0")]])]
  {
    let taken = rejects(mode, mutant, WALKS_OF_ANY_OWNER, found);
    assert_eq!(taken, every_owner(), "the owners that end in walks with mutant{mutant}");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_leftover_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_leftover_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn typed_leftover_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn typed_leftover_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
