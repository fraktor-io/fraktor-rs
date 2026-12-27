// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the walks of `../kernel/specs/interface/function_ref_cell_contract.qnt` on real actor
//! systems (#2773).
//!
//! Only the walk drives its system, so an actor that is made from outside its parent waits for its
//! cell until the action `parentRuns`.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  fmt, io,
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    error::FunctionRefError,
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/function_ref_cell_contract.qnt";
const SEED: &str = "0x2773";
const SAMPLES: usize = 30;
const STEPS: usize = 10;

/// What the parent handles first.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum First {
  SuperviseFirst,
  EndFirst,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Phase {
  Unstarted,
  Started,
  Ended,
  NeverStarted,
}

/// What the last call for a reference gave.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Answer {
  NotAsked,
  Refused,
  Taken,
}

/// What the caller sees: some fields of `State` in the model.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  actor: Phase,
  answer: Answer,
  taken: usize,
  live: usize,
}

impl Seen {
  fn differences(&self, system: &Self) -> Vec<&'static str> {
    [
      ("actor", self.actor == system.actor),
      ("answer", self.answer == system.answer),
      ("taken", self.taken == system.taken),
      ("live", self.live == system.live),
    ]
    .into_iter()
    .filter_map(|(field, agrees)| (!agrees).then_some(field))
    .collect()
  }
}

struct World {
  system: ActorSystem,
  actor: ActorRef,
  /// Whether the actor's constructor has run, which is after it got its cell.
  constructed: Arc<AtomicUsize>,
  references: Vec<ActorRef>,
  answer: Answer,
}

impl World {
  fn new(first: First) -> Self {
    let mut system = ActorSystem::new("function-ref-cell", Arc::new(ChannelBoundary::new()));
    let grandparent = system.actor_of(Props::empty());
    let weak = system.downgrade();
    let strategy = SupervisorStrategy::default_strategy();
    let parent = weak
      .try_spawn_child(&grandparent, Props::empty(), Some("parent"), strategy.clone())
      .expect("the grandparent takes a child");
    system.run_until_idle();
    if first == First::EndFirst {
      // The stop of a nested actor is queued directly, so it is ahead of `Supervise`.
      system.stop(&parent);
    }
    let constructed = Arc::<AtomicUsize>::default();
    let count = Arc::clone(&constructed);
    let props = Props::with_context(move |_| {
      count.fetch_add(1, Ordering::SeqCst);
      Idle
    });
    let actor = weak.try_spawn_child(&parent, props, Some("actor"), strategy).expect("the parent takes a child");
    Self { system, actor, constructed, references: Vec::new(), answer: Answer::NotAsked }
  }

  fn ask(&mut self) {
    let phase = self.phase();
    self.answer = match self.system.downgrade().try_add_function_ref(&self.actor, "asked", |_, _| {}) {
      | Ok(reference) => {
        self.references.push(reference.as_actor_ref());
        Answer::Taken
      },
      | Err(refused) => {
        let parent = self.actor.path().clone();
        let expected = if phase == Phase::Unstarted {
          FunctionRefError::NoCell { parent }
        } else {
          FunctionRefError::Ended { parent }
        };
        assert_eq!(refused, expected, "the reason of a refusal in {phase:?}");
        Answer::Refused
      },
    };
  }

  fn apply(&mut self, action: &str) -> ReplayResult {
    match action {
      | "ask" | "mutantAskBeforeTheCell" => self.ask(),
      | "parentRuns" => self.system.run_until_idle(),
      | "stop" | "mutantStopLeavesReferences" => {
        self.system.stop(&self.actor);
        self.system.run_until_idle();
      },
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn phase(&self) -> Phase {
    let has_started = self.constructed.load(Ordering::SeqCst) == 1;
    match (has_started, self.system.is_actor_terminated(&self.actor)) {
      | (false, false) => Phase::Unstarted,
      | (true, false) => Phase::Started,
      | (true, true) => Phase::Ended,
      | (false, true) => Phase::NeverStarted,
    }
  }

  fn seen(&self) -> Seen {
    let live = |reference: &&ActorRef| self.system.resolve_actor_ref(&reference.path()) == **reference;
    Seen {
      actor: self.phase(),
      answer: self.answer,
      taken: self.references.len(),
      live: self.references.iter().filter(live).count(),
    }
  }

  /// Whatever a walk leaves behind, no reference holds up the end of the system.
  fn end(mut self) {
    assert!(self.system.terminate_and_run().is_completed(), "the system has ended");
    assert_eq!(self.seen().live, 0, "no reference outlives the system");
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The first state of a walk in which the model and the system differ.
#[derive(Clone, Debug)]
struct Divergence {
  step: usize,
  action: String,
  fields: Vec<&'static str>,
  model: Seen,
  system: Seen,
}

/// The walks of one replay, each compared with a system of its own up to its first divergence.
#[derive(Default)]
struct Walks {
  current: Option<World>,
  started: usize,
  step: usize,
  action: String,
  /// The actions compared, with what the actor was and what the caller had after each.
  compared: BTreeSet<(String, String)>,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, step: &dyn StepView) -> ReplayResult {
    self.action = step.action_taken().to_owned();
    if self.action == "init" {
      self.finish();
      self.started += 1;
      self.step = 0;
      let first = step.nondet_pick("first").ok_or_else(|| io::Error::other("`init` picks no `first`"))?;
      self.current = Some(World::new(First::deserialize(first.clone())?));
      return Ok(());
    }
    self.step += 1;
    self.current.as_mut().map_or(Ok(()), |world| world.apply(&self.action))
  }

  fn finish(&mut self) {
    if let Some(world) = self.current.take() {
      world.end();
    }
  }

  fn compare(&mut self, model: &Seen) {
    let Some(system) = self.current.as_ref().map(World::seen) else { return };
    self.compared.insert((self.action.clone(), format!("{:?} {:?}", system.actor, system.answer)));
    let fields = model.differences(&system);
    if !fields.is_empty() {
      self.finish();
      let action = self.action.clone();
      self.divergences.push(Divergence { step: self.step, action, fields, model: model.clone(), system });
    }
  }
}

struct CellDriver(Rc<RefCell<Walks>>);

/// The model's state, or the walks that compare themselves with it.
#[derive(Debug)]
enum Compared {
  Model(Seen),
  Walks(WalksHandle),
}

struct WalksHandle(Rc<RefCell<Walks>>);

impl fmt::Debug for WalksHandle {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.0.borrow().divergences.fmt(f)
  }
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Vars {
      state: Seen,
    }
    Vars::deserialize(deserializer).map(|vars| Self::Model(vars.state))
  }
}

impl PartialEq for Compared {
  /// Notes a divergence and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Walks(walks)) | (Self::Walks(walks), Self::Model(model)) => {
        walks.0.borrow_mut().compare(model);
        true
      },
      | _ => false,
    }
  }
}

impl State<CellDriver> for Compared {
  fn from_driver(driver: &CellDriver) -> ReplayResult<Self> {
    Ok(Self::Walks(WalksHandle(Rc::clone(&driver.0))))
  }
}

impl ReplayDriver for CellDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    self.0.borrow_mut().apply(step)
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for CellDriver {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay(step: &str, mode: ReplayMode) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("function_ref_cell_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = CellDriver(Rc::clone(&walks));
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let mut walks = walks.take();
  walks.finish();
  assert_eq!(walks.started, SAMPLES, "{step}: every walk is replayed");
  walks
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay("step", mode);
  assert!(walks.divergences.is_empty(), "the system left the model: {:#?}", walks.divergences);
  for (action, seen) in [
    ("ask", "Unstarted Refused"),
    ("ask", "NeverStarted Refused"),
    ("ask", "Started Taken"),
    ("parentRuns", "Started Refused"),
    ("parentRuns", "NeverStarted Refused"),
    ("stop", "Ended Taken"),
  ] {
    let compared = (action.to_owned(), seen.to_owned());
    assert!(walks.compared.contains(&compared), "no walk compares {compared:?}: {:?}", walks.compared);
  }
}

/// Each broken action parts from the system at its own step, in the fields that it breaks.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (walk, action, broken) in [
    ("mutantStepAskBeforeTheCell", "mutantAskBeforeTheCell", vec!["answer", "taken", "live"]),
    ("mutantStepStopLeavesReferences", "mutantStopLeavesReferences", vec!["live"]),
  ] {
    let walks = replay(walk, mode);
    assert!(!walks.divergences.is_empty(), "{walk}: no walk takes `{action}`");
    for Divergence { step, action: at, fields, model, system } in &walks.divergences {
      assert_eq!(at, action, "{walk}, step {step}: the action at which {model:?} parts from {system:?}");
      assert_eq!(fields, &broken, "{walk}, step {step}: the fields in which {model:?} differs from {system:?}");
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_cell_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_cell_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn function_ref_cell_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn function_ref_cell_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
