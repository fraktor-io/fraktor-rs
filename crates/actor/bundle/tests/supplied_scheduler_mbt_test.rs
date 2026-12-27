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

//! Replays the walks of `../kernel/specs/boundary/supplied_scheduler_boundary.qnt` on
//! real actor systems (#2724).
//!
//! Each creation has a clock of its own that the walk moves, and a boundary without
//! threads, so a wheel turns exactly when the walk steps it.

mod support {
  mod idle_scheduler;

  pub(super) use idle_scheduler::IdleScheduler;
}

use std::{
  any::Any,
  cell::RefCell,
  collections::BTreeSet,
  fmt, io,
  panic::{catch_unwind, AssertUnwindSafe},
  rc::Rc,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{configuration::SchedulerSettings, ActorSystem},
    setup::{ActorSystemSetup, ClockSetup},
  },
  dispatch::{Dispatchers, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use support::IdleScheduler;

const SPEC: &str = "../kernel/specs/boundary/supplied_scheduler_boundary.qnt";
const SEED: &str = "0x2724";
const SAMPLES: usize = 30;
const STEPS: usize = 12;

const LONG_ENOUGH_TICK: Duration = Duration::from_millis(10);
/// Below the minimum of a wheel, which is 1 ms, or 10 ms on Windows.
const SHORT_TICK: Duration = Duration::from_nanos(1);
/// Within the range of a wheel.
const SHORT_SHUTDOWN: Duration = Duration::from_secs(1);
/// More than `i32::MAX` ticks of 10 ms.
const LONG_SHUTDOWN: Duration = Duration::from_secs(100_000_000);
/// `LightArrayRevolverScheduler.scala:73, 82`.
const TICK_ERROR: &str = "requirement failed: minimum supported pekko.scheduler.tick-duration";
/// `LightArrayRevolverScheduler.scala:252`.
const DELAY_ERROR: &str = "which is too far in future";

/// A clock that the walk moves.
#[derive(Default)]
struct HandClock(Mutex<Duration>);

impl HandClock {
  fn advance(&self, step: Duration) {
    *self.0.lock().expect("clock") += step;
  }
}

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().expect("clock")
  }
}

/// A platform that has a queue and nothing else.
#[derive(Default)]
struct ThreadlessBoundary(ChannelBoundary);

impl ShardBoundary for ThreadlessBoundary {
  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum SchedulerChoice {
  Wheel,
  Supplied,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Tick {
  LongEnough,
  TooShort,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum ShutdownTimeout {
  InRange,
  TooLong,
}

type Creation = (SchedulerChoice, Tick, ShutdownTimeout);

/// What the caller has: nothing yet, a system, or one of the errors.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Phase {
  NoSystem,
  Running,
  RefusedTick,
  RefusedDelay,
}

/// What the caller sees: the fields of `State` in the model but the contract.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  scheduler: SchedulerChoice,
  system: Phase,
  turned: bool,
}

impl Seen {
  fn differences(&self, system: &Self) -> Vec<&'static str> {
    [
      ("scheduler", self.scheduler == system.scheduler),
      ("system", self.system == system.system),
      ("turned", self.turned == system.turned),
    ]
    .into_iter()
    .filter_map(|(field, agrees)| (!agrees).then_some(field))
    .collect()
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

/// Returns the message of a start that a verification in a constructor stopped.
fn panic_message(panic: &(dyn Any + Send)) -> String {
  let text = panic.downcast_ref::<&str>().map(|text| (*text).to_owned());
  text.or_else(|| panic.downcast_ref::<String>().cloned()).unwrap_or_else(|| "no text".to_owned())
}

struct World {
  scheduler: SchedulerChoice,
  phase: Phase,
  turned: bool,
  clock: Arc<HandClock>,
  system: Option<ActorSystem>,
}

impl World {
  fn new() -> Self {
    Self {
      scheduler: SchedulerChoice::Wheel,
      phase: Phase::NoSystem,
      turned: false,
      clock: Arc::default(),
      system: None,
    }
  }

  fn setup(&self, (scheduler, tick, timeout): Creation) -> ActorSystemSetup {
    let base = match scheduler {
      | SchedulerChoice::Wheel => ActorSystemSetup::empty(),
      | SchedulerChoice::Supplied => IdleScheduler::setup(),
    };
    let tick = match tick {
      | Tick::LongEnough => LONG_ENOUGH_TICK,
      | Tick::TooShort => SHORT_TICK,
    };
    let timeout = match timeout {
      | ShutdownTimeout::InRange => SHORT_SHUTDOWN,
      | ShutdownTimeout::TooLong => LONG_SHUTDOWN,
    };
    base
      .with_setup(ClockSetup::new(Arc::<HandClock>::clone(&self.clock)))
      .with_setup(SchedulerSettings::new(tick))
      .with_setup(Dispatchers::with_defaults().with_shutdown_timeout(DEFAULT_DISPATCHER_ID, timeout))
  }

  fn create(&mut self, creation: Creation) {
    self.clock = Arc::default();
    self.scheduler = creation.0;
    self.turned = false;
    let setup = self.setup(creation);
    let boundary = Arc::new(ThreadlessBoundary::default());
    let start = catch_unwind(AssertUnwindSafe(|| ActorSystem::try_with_setup("supplied-scheduler", boundary, setup)));
    self.phase = match start {
      | Ok(Ok(system)) => {
        self.system = Some(system);
        Phase::Running
      },
      | Ok(Err(refused)) => {
        let message = refused.to_string();
        assert!(message.contains(DELAY_ERROR), "the error does not name the delay: {message}");
        Phase::RefusedDelay
      },
      | Err(panic) => {
        let message = panic_message(&*panic);
        assert!(message.starts_with(TICK_ERROR), "the start does not name the tick: {message}");
        Phase::RefusedTick
      },
    };
  }

  /// Lets more than a tick pass, and steps the scheduler once.
  fn pass_time(&mut self) {
    self.clock.advance(LONG_ENOUGH_TICK * 2);
    let system = self.system.as_ref().expect("time passes in a running system");
    self.turned = system.advance_scheduler_tick() == TickOutcome::Advanced;
  }

  fn release(&mut self) {
    if let Some(mut system) = self.system.take() {
      drop(system.terminate());
      system.run_until_idle();
    }
    self.phase = Phase::NoSystem;
    self.turned = false;
  }

  /// Takes the step of the model, and returns the creation that it asks for.
  fn apply(&mut self, action: &str, step: &dyn StepView) -> ReplayResult<Option<Creation>> {
    let creation = match action {
      | "create" => (pick(step, "scheduler")?, pick(step, "tick")?, pick(step, "timeout")?),
      | "mutantCreateVerifiesTheTick" => (SchedulerChoice::Supplied, Tick::TooShort, ShutdownTimeout::InRange),
      | "mutantCreateLimitsTheDelay" => (SchedulerChoice::Supplied, Tick::LongEnough, ShutdownTimeout::TooLong),
      | "passTime" | "mutantPassTimeTurnsAnIdleWheel" => {
        self.pass_time();
        return Ok(None);
      },
      | "release" => {
        self.release();
        return Ok(None);
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    };
    self.create(creation);
    Ok(Some(creation))
  }

  fn seen(&self) -> Seen {
    Seen { scheduler: self.scheduler, system: self.phase, turned: self.turned }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    self.release();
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

/// The walks of one replay, each compared with systems of its own up to its first
/// divergence.
#[derive(Default)]
struct Walks {
  current: Option<World>,
  started: usize,
  step: usize,
  action: String,
  creation: Option<Creation>,
  /// The creations compared.
  creations: BTreeSet<Creation>,
  /// The schedulers beside which time passed, with whether a wheel turned.
  passed: BTreeSet<(SchedulerChoice, bool)>,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, step: &dyn StepView) -> ReplayResult {
    self.action = step.action_taken().to_owned();
    self.creation = None;
    if self.action == "init" {
      self.started += 1;
      self.step = 0;
      self.current = Some(World::new());
      return Ok(());
    }
    self.step += 1;
    if let Some(world) = self.current.as_mut() {
      self.creation = world.apply(&self.action, step)?;
    }
    Ok(())
  }

  fn compare(&mut self, model: &Seen) {
    let Some(system) = self.current.as_ref().map(World::seen) else { return };
    self.creations.extend(self.creation);
    if self.action == "passTime" {
      self.passed.insert((system.scheduler, system.turned));
    }
    let fields = model.differences(&system);
    if !fields.is_empty() {
      self.current = None;
      let action = self.action.clone();
      self.divergences.push(Divergence { step: self.step, action, fields, model: model.clone(), system });
    }
  }
}

struct SchedulerDriver(Rc<RefCell<Walks>>);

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

impl State<SchedulerDriver> for Compared {
  fn from_driver(driver: &SchedulerDriver) -> ReplayResult<Self> {
    Ok(Self::Walks(WalksHandle(Rc::clone(&driver.0))))
  }
}

impl ReplayDriver for SchedulerDriver {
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

impl Driver for SchedulerDriver {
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
      main: Some("supplied_scheduler_boundary".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = SchedulerDriver(Rc::clone(&walks));
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let walks = walks.take();
  assert_eq!(walks.started, SAMPLES, "{step}: every walk is replayed");
  walks
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay("step", mode);
  assert!(walks.divergences.is_empty(), "the system left the model: {:#?}", walks.divergences);
  assert_eq!(walks.creations.len(), 8, "every creation is compared: {:?}", walks.creations);
  let passed: Vec<_> = walks.passed.into_iter().collect();
  let expected = [(SchedulerChoice::Wheel, true), (SchedulerChoice::Supplied, false)];
  assert_eq!(passed, expected, "time passes beside each scheduler, and only a wheel turns");
}

/// Each old behavior parts from the system at its own step, in the field that it
/// changes.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (walk, action, broken, wrong) in [
    ("mutantStepCreateVerifiesTheTick", "mutantCreateVerifiesTheTick", "system", (Phase::RefusedTick, false)),
    ("mutantStepCreateLimitsTheDelay", "mutantCreateLimitsTheDelay", "system", (Phase::RefusedDelay, false)),
    ("mutantStepPassTimeTurnsAnIdleWheel", "mutantPassTimeTurnsAnIdleWheel", "turned", (Phase::Running, true)),
  ] {
    let walks = replay(walk, mode);
    assert!(!walks.divergences.is_empty(), "{walk}: no walk takes `{action}`");
    for Divergence { step, action: at, fields, model, system } in &walks.divergences {
      assert_eq!(at, action, "{walk}, step {step}: the action at which {model:?} parts from {system:?}");
      assert_eq!(fields, &[broken], "{walk}, step {step}: the fields in which {model:?} differs from {system:?}");
      assert_eq!((model.system, model.turned), wrong, "{walk}, step {step}: what the old behavior shows");
      let right = Seen { scheduler: SchedulerChoice::Supplied, system: Phase::Running, turned: false };
      assert_eq!(system, &right, "{walk}, step {step}: what the system shows");
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supplied_scheduler_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supplied_scheduler_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn supplied_scheduler_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn supplied_scheduler_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
