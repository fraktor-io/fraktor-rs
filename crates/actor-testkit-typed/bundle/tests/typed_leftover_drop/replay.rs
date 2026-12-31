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
//! real typed actor.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::rc::Rc;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use super::replay_trail::{differences_after, Compared, Differences, Fields, Trail};
use super::stage::{Holder, Order, Stage};

const SPEC: &str = "../../actor-typed/kernel/specs/boundary/typed_leftover_drop_boundary.qnt";
const MAIN: &str = "typed_leftover_drop_boundary";
const SEED: &str = "0x3899";
const WALKS: (usize, usize) = (100, 6);
const MUTANT_WALKS: (usize, usize) = (100, 3);
const HOLDERS: [Holder; 4] = [Holder::Mailbox, Holder::Stash, Holder::Adapters, Holder::Timers];

/// What the system has shown of the actor so far.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  dropped: BTreeMap<Holder, usize>,
  errors: usize,
  dead_letters: usize,
  post_stops: usize,
  parent_told: bool,
  others_run: bool,
}

impl Observed {
  fn of(stage: &Stage) -> Self {
    Self {
      dropped: HOLDERS.into_iter().map(|holder| (holder, stage.dropped(holder))).collect(),
      errors: stage.errors(),
      dead_letters: stage.dead_letters(),
      post_stops: stage.post_stops(),
      parent_told: stage.parent_is_told(),
      others_run: stage.others_run(),
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("droppedMailbox", self.dropped[&Holder::Mailbox].to_string()),
      ("droppedStash", self.dropped[&Holder::Stash].to_string()),
      ("droppedAdapters", self.dropped[&Holder::Adapters].to_string()),
      ("droppedTimers", self.dropped[&Holder::Timers].to_string()),
      ("errors", self.errors.to_string()),
      ("deadLetters", self.dead_letters.to_string()),
      ("postStops", self.post_stops.to_string()),
      ("parentTold", self.parent_told.to_string()),
      ("othersRun", self.others_run.to_string()),
    ]
  }
}

/// The containers with values at the end of an actor, and whether a walk cleared the buffer.
type Taken = BTreeSet<(&'static str, Option<Holder>)>;

struct StageDriver {
  stage: Option<Stage>,
  held: BTreeSet<Holder>,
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
      | "hold" => {
        let holder = step.nondet_pick("holder").ok_or_else(|| io::Error::other("missing nondet pick `holder`"))?;
        let holder = Holder::deserialize(holder.clone())?;
        self.held.insert(holder);
        self.order(Order::Hold(holder));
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
  let driver = StageDriver { stage: None, held: BTreeSet::new(), trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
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
  assert_eq!(differences, Differences::new(), "the end of a typed actor follows {MAIN}.qnt");
  let every = HOLDERS.into_iter().map(|holder| ("end", Some(holder))).chain([("clear", None)]).collect::<Taken>();
  assert_eq!(taken, every, "the walks end with every container, and clear the buffer");
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

fn rejects_each_mutant(mode: ReplayMode) {
  let mutants: [(&str, &[ExpectedDiff]); 6] = [
    ("SecondPanicAborts", &[("parentTold", "false", "true"), ("othersRun", "false", "true")]),
    ("PanicLeavesRest", &[("droppedAdapters", "1", "2")]),
    ("HandOverGoesOn", &[("deadLetters", "2", "1")]),
    ("EveryPanicIsAnError", &[("errors", "2", "0")]),
    ("TimersReplacePostStop", &[("errors", "1", "0"), ("postStops", "0", "1")]),
    ("ClearFailsActor", &[("errors", "1", "0"), ("postStops", "1", "0"), ("parentTold", "true", "false")]),
  ];
  for (mutant, expected) in mutants {
    let (differences, _) = replay(mode, &format!("mutantStep{mutant}"), MUTANT_WALKS);
    assert_eq!(differences, differences_after(&format!("mutant{mutant}"), expected), "walks with mutant{mutant}");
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
