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

//! Replays the walks of
//! `../../actor/kernel/specs/boundary/actor_ref_provider_lifecycle_boundary.qnt` on real actor
//! systems (#2500).
//!
//! Each start has a wheel that the walk can look at after the start has failed, and the
//! wheel has its thread. The given provider wraps the local one and does what the walk
//! says when the parent asks it for the walk's actor.

mod support {
  mod replay_trail;
  mod spawner_boundary;

  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use spawner_boundary::SpawnerBoundary;
}

use std::{
  cell::RefCell,
  collections::BTreeSet,
  io,
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  rc::Rc,
  sync::{Arc, Mutex, MutexGuard},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{StdThreadSpawner, SystemClock};
use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_ref_provider::{ActorOfRequest, ActorRefProvider, LocalActorRefProvider},
    actor_system::{configuration::SchedulerSettings, ActorSystem, WeakActorSystem},
    error::{ActorCreationError, ConfigurationError},
    scheduler::{LightArrayRevolverScheduler, Scheduler},
    setup::{ActorSystemSetup, BootstrapSetup, SchedulerSetup},
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Props, ProviderSelection,
  },
  message::Message,
};
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};
use support::{differences_after, Compared, Differences, Fields, SpawnerBoundary, Trail};

const SPEC: &str = "../../actor/kernel/specs/boundary/actor_ref_provider_lifecycle_boundary.qnt";
const SEED: &str = "0x2500";
const SAMPLES: usize = 40;
const STEPS: usize = 14;
const SYSTEM: &str = "provider-lifecycle";
const NAME: &str = "walker";
const REFUSAL: &str = "the provider has no place for it";
const NO_TRANSPORT: &str = "the factory has no transport";
const UNKNOWN_DISPATCHER: &str = "unknown-dispatcher";

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Selection {
  #[serde(rename = "LocalSelection")]
  Local,
  #[serde(rename = "RemoteSelection")]
  Remote,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Factory {
  #[serde(rename = "NoFactory")]
  Missing,
  #[serde(rename = "FactoryMakes")]
  Makes,
  #[serde(rename = "FactoryFails")]
  Fails,
  #[serde(rename = "FactoryPanics")]
  Panics,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Phase {
  NoSystem,
  Running,
  RefusedSelection,
  RefusedByFactory,
  Unwound,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum WheelState {
  NoScheduler,
  Open,
  Closed,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
#[expect(clippy::enum_variant_names, reason = "the names of the model")]
enum Provider {
  NoProvider,
  LocalProvider,
  GivenProvider,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum FactoryCall {
  NotCalled,
  CalledBesideScheduler,
  CalledWithoutScheduler,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Name {
  Free,
  Held,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Answer {
  Creates,
  Refuses,
  Panics,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Ending {
  NoOutcome,
  Created,
  NameTaken,
  RefusedByProvider,
  ProviderUnwound,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Ask {
  NotAsked,
  AskedWhileHeld,
  AskedWhileFree,
}

/// The fields of `State` in the model but the contract.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  system: Phase,
  scheduler: WheelState,
  provider: Provider,
  factory_call: FactoryCall,
  name: Name,
  outcome: Ending,
  ask: Ask,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("system", format!("{:?}", self.system)),
      ("scheduler", format!("{:?}", self.scheduler)),
      ("provider", format!("{:?}", self.provider)),
      ("factoryCall", format!("{:?}", self.factory_call)),
      ("name", format!("{:?}", self.name)),
      ("outcome", format!("{:?}", self.outcome)),
      ("ask", format!("{:?}", self.ask)),
    ]
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Asks a parent whether it refuses `NAME` for another actor. No actor comes of it: a
/// free name is reserved, and the unknown dispatcher then refuses the actor.
fn name_under(system: &WeakActorSystem, parent: &ActorRef) -> Name {
  let props = Props::new(|| Idle).with_dispatcher(UNKNOWN_DISPATCHER);
  match system.try_spawn_child(parent, props, Some(NAME), SupervisorStrategy::default_strategy()) {
    | Err(ActorCreationError::InvalidName(_)) => Name::Held,
    | Err(ActorCreationError::Configuration(_)) => Name::Free,
    | other => panic!("the question for the name has another answer: {other:?}"),
  }
}

/// What the walk, the threads, the factory and the given provider of one start tell each
/// other.
#[derive(Default)]
struct Notes {
  wheel: Option<Arc<LightArrayRevolverScheduler>>,
  has_scheduler_thread: bool,
  factory_call: Option<FactoryCall>,
  /// Whether the given provider was asked for an actor.
  serves: bool,
  /// What the provider does with the next actor, and the system that asks for it. It
  /// makes every other actor at once.
  order: Option<(Answer, WeakActorSystem)>,
  ask: Option<Ask>,
}

#[derive(Clone, Default)]
struct Desk(Arc<Mutex<Notes>>);

impl Desk {
  fn notes(&self) -> MutexGuard<'_, Notes> {
    self.0.lock().expect("notes")
  }

  fn wheel_state(&self) -> WheelState {
    match self.notes().wheel.as_ref().map(|wheel| wheel.is_closed()) {
      | None => WheelState::NoScheduler,
      | Some(false) => WheelState::Open,
      | Some(true) => WheelState::Closed,
    }
  }
}

/// Starts the threads of the system, and notes the one of the scheduler.
struct NotedThreads(Desk);

impl ThreadSpawner for NotedThreads {
  fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    self.0.notes().has_scheduler_thread |= name.starts_with(&format!("{SYSTEM}-scheduler"));
    StdThreadSpawner.spawn(name, task)
  }
}

/// Wraps the local provider, as Pekko's remote provider does.
struct GivenProvider {
  local: LocalActorRefProvider,
  desk: Desk,
}

impl ActorRefProvider for GivenProvider {
  fn root_path(&self) -> &ActorPath {
    self.local.root_path()
  }

  fn default_address(&self) -> Option<&Address> {
    self.local.default_address()
  }

  fn external_address_for(&self, address: &Address) -> Option<Address> {
    self.local.external_address_for(address)
  }

  fn actor_of(&self, request: ActorOfRequest<'_>) -> Result<ActorRef, ActorCreationError> {
    let order = {
      let mut notes = self.desk.notes();
      notes.serves = true;
      notes.order.take()
    };
    let Some((answer, system)) = order else { return self.local.actor_of(request) };
    assert_eq!(request.path().name(), NAME, "the provider is asked for the actor of the walk");
    let ask = match name_under(&system, request.supervisor()) {
      | Name::Held => Ask::AskedWhileHeld,
      | Name::Free => Ask::AskedWhileFree,
    };
    self.desk.notes().ask = Some(ask);
    match answer {
      | Answer::Creates => self.local.actor_of(request),
      | Answer::Refuses => Err(ConfigurationError::new(REFUSAL.to_owned()).into()),
      | Answer::Panics => panic_any(REFUSAL),
    }
  }

  fn root_guardian_at(&self, address: &Address) -> ActorRef {
    self.local.root_guardian_at(address)
  }

  fn resolve_actor_ref(&self, path: &ActorPath) -> ActorRef {
    self.local.resolve_actor_ref(path)
  }

  fn resolve_actor_ref_str(&self, path: &str) -> ActorRef {
    self.local.resolve_actor_ref_str(path)
  }
}

fn bootstrap(selection: Selection, factory: Factory, desk: &Desk) -> BootstrapSetup {
  let selection = match selection {
    | Selection::Local => ProviderSelection::Local,
    | Selection::Remote => ProviderSelection::Remote,
  };
  if factory == Factory::Missing {
    return BootstrapSetup::new().with_actor_ref_provider(selection);
  }
  let desk = desk.clone();
  let make = move |local: LocalActorRefProvider| {
    let runs = desk.wheel_state() == WheelState::Open && desk.notes().has_scheduler_thread;
    let call = if runs { FactoryCall::CalledBesideScheduler } else { FactoryCall::CalledWithoutScheduler };
    desk.notes().factory_call = Some(call);
    match factory {
      | Factory::Fails => Err(ConfigurationError::new(NO_TRANSPORT.to_owned())),
      | Factory::Panics => panic_any(NO_TRANSPORT),
      | Factory::Makes | Factory::Missing => {
        let provider: Arc<dyn ActorRefProvider> = Arc::new(GivenProvider { local, desk: desk.clone() });
        Ok(provider)
      },
    }
  };
  BootstrapSetup::new().with_actor_ref_provider_factory(selection, Arc::new(make))
}

/// The last start of a walk, and the last creation in its system.
struct World {
  desk: Desk,
  phase: Phase,
  system: Option<ActorSystem>,
  outcome: Ending,
  ask: Ask,
}

impl World {
  fn new() -> Self {
    Self { desk: Desk::default(), phase: Phase::NoSystem, system: None, outcome: Ending::NoOutcome, ask: Ask::NotAsked }
  }

  fn start(&mut self, selection: Selection, factory: Factory) {
    *self = Self::new();
    let made = self.desk.clone();
    let scheduler = SchedulerSetup::new(move |_, _, _| {
      let wheel = LightArrayRevolverScheduler::new(SchedulerSettings::defaults(), Arc::new(SystemClock::new()));
      let wheel = Arc::new(wheel);
      made.notes().wheel = Some(Arc::clone(&wheel));
      wheel as Arc<dyn Scheduler>
    });
    let setup = ActorSystemSetup::empty().with_setup(scheduler).with_setup(bootstrap(selection, factory, &self.desk));
    let threads = Arc::new(NotedThreads(self.desk.clone()));
    let boundary = Arc::new(SpawnerBoundary::new(ChannelBoundary::new(), threads));
    let start = catch_unwind(AssertUnwindSafe(|| ActorSystem::try_with_setup(SYSTEM, boundary, setup)));
    self.phase = match start {
      | Ok(Ok(system)) => {
        self.system = Some(system);
        Phase::Running
      },
      | Ok(Err(refused)) if refused.to_string() == NO_TRANSPORT => Phase::RefusedByFactory,
      | Ok(Err(refused)) => {
        let message = refused.to_string();
        assert!(message.contains("RemoteActorRefProvider"), "the error does not name the selection: {message}");
        Phase::RefusedSelection
      },
      | Err(panic) => {
        assert_eq!(panic.downcast_ref(), Some(&NO_TRANSPORT), "the start unwinds with the panic of the factory");
        Phase::Unwound
      },
    };
  }

  fn create(&mut self, answer: Answer) {
    let system = self.system.as_mut().expect("a running system creates");
    {
      let mut notes = self.desk.notes();
      notes.order = Some((answer, system.downgrade()));
      notes.ask = None;
    }
    let creation = catch_unwind(AssertUnwindSafe(|| system.actor_of_named(Props::new(|| Idle), NAME)));
    self.outcome = match creation {
      | Ok(Ok(_)) => Ending::Created,
      | Ok(Err(ActorCreationError::InvalidName(_))) => Ending::NameTaken,
      | Ok(Err(ActorCreationError::Configuration(refused))) => {
        assert_eq!(refused.to_string(), REFUSAL, "the caller gets the refusal of the provider");
        Ending::RefusedByProvider
      },
      | Ok(Err(other)) => panic!("the creation has another end: {other}"),
      | Err(panic) => {
        assert_eq!(panic.downcast_ref(), Some(&REFUSAL), "the creation unwinds with the panic of the provider");
        Ending::ProviderUnwound
      },
    };
    let mut notes = self.desk.notes();
    notes.order = None;
    self.ask = notes.ask.take().unwrap_or(Ask::NotAsked);
  }

  fn release(&mut self) {
    if let Some(mut system) = self.system.take() {
      drop(system.terminate());
      system.run_until_idle();
      self.phase = Phase::NoSystem;
      self.outcome = Ending::NoOutcome;
      self.ask = Ask::NotAsked;
      self.desk.notes().factory_call = None;
    }
  }

  fn seen(&self) -> Seen {
    let name = self.system.as_ref().map_or(Name::Free, |system| name_under(&system.downgrade(), &system.guardian()));
    let provider = match (&self.system, self.desk.notes().serves) {
      | (None, _) => Provider::NoProvider,
      | (Some(_), false) => Provider::LocalProvider,
      | (Some(_), true) => Provider::GivenProvider,
    };
    Seen {
      system: self.phase,
      scheduler: self.desk.wheel_state(),
      provider,
      factory_call: self.desk.notes().factory_call.unwrap_or(FactoryCall::NotCalled),
      name,
      outcome: self.outcome,
      ask: self.ask,
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    self.release();
  }
}

/// The starts and the answers of the provider that a replay has compared.
#[derive(Default)]
struct Covered {
  starts: BTreeSet<(Selection, Factory)>,
  answers: BTreeSet<Answer>,
}

struct ProviderLifecycle {
  trail: Rc<RefCell<Trail>>,
  covered: Rc<RefCell<Covered>>,
  world: World,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

impl ReplayDriver for ProviderLifecycle {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => self.world = World::new(),
      | "start" => {
        let (selection, factory) = (pick(step, "selection")?, pick(step, "factory")?);
        self.world.start(selection, factory);
        self.covered.borrow_mut().starts.insert((selection, factory));
      },
      | "create" => {
        let answer = pick(step, "answer")?;
        self.world.create(answer);
        if self.world.ask != Ask::NotAsked {
          self.covered.borrow_mut().answers.insert(answer);
        }
      },
      | "release" => self.world.release(),
      | "mutantStartLeavesTheScheduler" => self.world.start(Selection::Remote, pick(step, "broken")?),
      | "mutantStartFallsBack" => self.world.start(Selection::Remote, Factory::Missing),
      | "mutantRefusalKeepsTheName" => self.world.create(Answer::Refuses),
      | "mutantUnwindKeepsTheName" => self.world.create(Answer::Panics),
      | "mutantAskComesFirst" => self.world.create(Answer::Creates),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Compared::observed(self.world.seen(), &self.trail))
  }
}

impl State<ProviderLifecycle> for Compared<Seen> {
  fn from_driver(driver: &ProviderLifecycle) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for ProviderLifecycle {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks that take the steps of `step`. Returns what was compared, and where
/// the systems leave the model.
fn replay(step: &str, mode: ReplayMode) -> (Covered, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let covered = Rc::<RefCell<Covered>>::default();
  let driver = ProviderLifecycle { trail: Rc::clone(&trail), covered: Rc::clone(&covered), world: World::new() };
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("actor_ref_provider_lifecycle_boundary".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, SAMPLES * (STEPS + 1), "{step}: every step of every walk is replayed");
  (covered.take(), differences)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (covered, differences) = replay("step", mode);
  assert!(differences.is_empty(), "the system left the model: {differences:#?}");
  assert_eq!(covered.starts.len(), 8, "each selection meets each factory: {:?}", covered.starts);
  assert_eq!(covered.answers.len(), 3, "the provider gives each answer: {:?}", covered.answers);
}

/// Each broken version parts from the system at its own step alone, in the fields that
/// it breaks: a field, its value in the model, and its value in the system.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let left = differences_after("mutantStartLeavesTheScheduler", &[("scheduler", "Open", "Closed")]);
  let fallen_back = differences_after(
    "mutantStartFallsBack",
    &[
      ("system", "Running", "RefusedSelection"),
      ("scheduler", "Open", "Closed"),
      ("provider", "LocalProvider", "NoProvider"),
    ],
  );
  let refused = differences_after("mutantRefusalKeepsTheName", &[("name", "Held", "Free")]);
  let unwound = differences_after("mutantUnwindKeepsTheName", &[("name", "Held", "Free")]);
  let asked = differences_after("mutantAskComesFirst", &[("ask", "AskedWhileFree", "AskedWhileHeld")]);
  for (walk, expected) in [
    ("mutantStepStartLeavesTheScheduler", left),
    ("mutantStepStartFallsBack", fallen_back),
    ("mutantStepRefusalKeepsTheName", refused),
    ("mutantStepUnwindKeepsTheName", unwound),
    ("mutantStepAskComesFirst", asked),
  ] {
    let differences = replay(walk, mode).1;
    assert_eq!(differences, expected, "{walk}: the action and the fields in which the system differs");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_ref_provider_lifecycle_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_ref_provider_lifecycle_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn actor_ref_provider_lifecycle_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn actor_ref_provider_lifecycle_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
