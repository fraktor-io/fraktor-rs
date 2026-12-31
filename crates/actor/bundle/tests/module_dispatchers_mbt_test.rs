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

//! Replays the walks of `../kernel/specs/interface/module_dispatchers_contract.qnt` on
//! real actor systems (#3059).
//!
//! Each start of a walk creates a system whose application and whose module define the
//! same dispatcher. An actor on that dispatcher then shows whose factory made the
//! executor, with which sizes and threads, and whether an interceptor watches it.
//!
//! An application can give the sizes in its `Dispatchers` or in its `DispatchSettings`.
//! The model has one configuration of the application, so each walk runs with both.

mod support {
  mod replay_trail;
  mod replay_walks;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use replay_walks::walks;
}

use std::{
  cell::RefCell,
  collections::BTreeSet,
  fmt, io,
  num::NonZeroUsize,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dispatch_settings::DispatchSettings,
    setup::{ActorSystemSetup, Setup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{
    DispatcherConfig, DispatcherKind, Dispatchers, MessageDispatcherInterceptor, Throughput, DEFAULT_DISPATCHER_ID,
  },
  message::Message,
};
use fraktor_actor_port::{executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result as ReplayResult, State, Step};
use serde::{de::DeserializeOwned, Deserialize};
use support::{differences_after, walks, Compared, Differences, Fields, Trail};

const SPEC: (&str, &str, &str) =
  ("../kernel/specs/interface/module_dispatchers_contract.qnt", "module_dispatchers_contract", "0x3059");
const WALKS: (usize, usize) = (80, 16);
const SYSTEM: &str = "module-dispatchers";
const DISPATCHER: &str = "module.pool";
const REFUSAL: &str = "Dispatcher [module.pool] has no thread pool executor registered before its interceptor";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum NamedType {
  NoType,
  Dispatcher,
  PinnedDispatcher,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum OptionalSize {
  NoSize,
  Size(usize),
}

impl OptionalSize {
  fn get(self) -> Option<usize> {
    match self {
      | Self::NoSize => None,
      | Self::Size(size) => Some(size),
    }
  }

  fn of(size: Option<usize>) -> Self {
    size.map_or(Self::NoSize, Self::Size)
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum Registration {
  NotRegistered,
  Plain,
  Watched,
  Pinned,
  InterceptorAlone,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Maker {
  #[serde(rename = "DefaultFactory")]
  Default,
  #[serde(rename = "ApplicationFactory")]
  Application,
  #[serde(rename = "ModuleFactory")]
  Module,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Threads {
  SharedThreads,
  OneThreadPerActor,
}

/// What the actor on the dispatcher has shown.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct Running {
  maker: Maker,
  threads: Threads,
  minimum: OptionalSize,
  maximum: OptionalSize,
  watched: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  NotStarted,
  Refused,
  NotConfigured,
  Runs(Running),
}

impl Outcome {
  fn name(&self) -> &'static str {
    match self {
      | Self::NotStarted => "NotStarted",
      | Self::Refused => "Refused",
      | Self::NotConfigured => "NotConfigured",
      | Self::Runs(_) => "Runs",
    }
  }
}

/// The field of `State` in the model that a caller can see.
#[derive(Debug, Deserialize)]
struct Seen {
  outcome: Outcome,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let mut fields = vec![("outcome", self.outcome.name().to_owned())];
    let running = if let Outcome::Runs(running) = &self.outcome { Some(running) } else { None };
    let text = |value: Option<&dyn fmt::Debug>| value.map_or_else(|| "-".to_owned(), |value| format!("{value:?}"));
    fields.extend([
      ("maker", text(running.map(|running| &running.maker as &dyn fmt::Debug))),
      ("threads", text(running.map(|running| &running.threads as &dyn fmt::Debug))),
      ("minimum", text(running.map(|running| &running.minimum as &dyn fmt::Debug))),
      ("maximum", text(running.map(|running| &running.maximum as &dyn fmt::Debug))),
      ("watched", text(running.map(|running| &running.watched as &dyn fmt::Debug))),
    ]);
    fields
  }
}

/// What the factories of one system were asked for on the dispatcher.
type Made = Arc<Mutex<Vec<Running>>>;

/// Makes real pools, and notes those of the dispatcher.
struct NotingFactory {
  maker: Maker,
  made: Made,
  pool: ThreadPoolExecutorFactory,
}

impl NotingFactory {
  fn shared(maker: Maker, made: &Made) -> Arc<dyn DispatcherExecutorFactory> {
    let pool = ThreadPoolExecutorFactory::new(NonZeroUsize::MIN);
    Arc::new(Self { maker, made: Arc::clone(made), pool })
  }

  fn note(&self, name: &str, threads: Threads, settings: &ExecutorSettings) {
    if name.starts_with(&format!("{SYSTEM}-{DISPATCHER}")) {
      self.made.lock().expect("executors").push(Running {
        maker: self.maker,
        threads,
        minimum: OptionalSize::of(settings.parallelism_min),
        maximum: OptionalSize::of(settings.parallelism_max),
        watched: false,
      });
    }
  }
}

impl DispatcherExecutorFactory for NotingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.note(name, Threads::SharedThreads, &ExecutorSettings::empty());
    self.pool.create(name)
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.note(name, Threads::SharedThreads, settings);
    self.pool.create(name)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.note(name, Threads::OneThreadPerActor, &ExecutorSettings::empty());
    self.pool.create_pinned(name)
  }
}

/// Notes that an actor attached to the dispatcher.
#[derive(Default)]
struct Watcher(AtomicBool);

impl MessageDispatcherInterceptor for Watcher {
  fn register(&self, _actor: &ActorRef) {
    self.0.store(true, Ordering::SeqCst);
  }
}

/// Where the application gives the sizes of the dispatcher.
#[derive(Clone, Copy, Debug)]
enum SizesIn {
  Dispatchers,
  DispatchSettings,
}

const BOTH_PLACES: [SizesIn; 2] = [SizesIn::Dispatchers, SizesIn::DispatchSettings];

/// What the application or the module says about the dispatcher.
#[derive(Clone, Copy, Debug)]
struct Definition {
  named: NamedType,
  minimum: OptionalSize,
  maximum: OptionalSize,
  registration: Registration,
}

impl Definition {
  const NOTHING: Self = Self {
    named: NamedType::NoType,
    minimum: OptionalSize::NoSize,
    maximum: OptionalSize::NoSize,
    registration: Registration::NotRegistered,
  };

  fn configures(&self) -> bool {
    self.named != NamedType::NoType || self.minimum != OptionalSize::NoSize || self.maximum != OptionalSize::NoSize
  }

  fn sizes(&self) -> Option<ExecutorSettings> {
    let mut settings = ExecutorSettings::empty();
    settings.parallelism_min = self.minimum.get();
    settings.parallelism_max = self.maximum.get();
    (settings != ExecutorSettings::empty()).then_some(settings)
  }

  /// Splits the definition into the setups of an application that gives the sizes in `place`.
  fn split(&self, place: SizesIn) -> (Self, DispatchSettings) {
    let mut configured = DispatchSettings::new();
    match (place, self.sizes()) {
      | (SizesIn::DispatchSettings, Some(sizes)) => {
        configured.set_dispatcher_executor_settings(DISPATCHER, sizes);
        (Self { minimum: OptionalSize::NoSize, maximum: OptionalSize::NoSize, ..*self }, configured)
      },
      | _ => (*self, configured),
    }
  }

  fn table(&self, maker: Maker, made: &Made, watcher: &Arc<Watcher>) -> Dispatchers {
    let kind = match self.named {
      | NamedType::NoType => None,
      | NamedType::Dispatcher => Some(DispatcherKind::ForkJoin),
      | NamedType::PinnedDispatcher => Some(DispatcherKind::Pinned),
    };
    let configs = kind.map(|kind| DispatcherConfig { id: DISPATCHER.into(), kind });
    let mut table = Dispatchers::new(configs.into_iter().collect());
    if let Some(settings) = self.sizes() {
      table = table.with_executor_settings(DISPATCHER, settings);
    }
    let factory = NotingFactory::shared(maker, made);
    let interceptor = Arc::<Watcher>::clone(watcher);
    match self.registration {
      | Registration::NotRegistered => table,
      | Registration::Plain => table.with_executor(DISPATCHER, factory, Throughput::new(1)),
      | Registration::Watched => {
        table.with_executor(DISPATCHER, factory, Throughput::new(1)).with_interceptor(DISPATCHER, interceptor)
      },
      | Registration::Pinned => table.with_pinned(DISPATCHER, factory),
      | Registration::InterceptorAlone => table.with_interceptor(DISPATCHER, interceptor),
    }
  }
}

/// The setup of a module, which brings its dispatchers along.
#[derive(Debug)]
struct ModuleSetup(Dispatchers);

impl Setup for ModuleSetup {
  fn default_dispatchers(&self) -> Option<Dispatchers> {
    Some(self.0.clone())
  }
}

struct Echo(mpsc::Sender<()>);

impl Actor for Echo {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.send(()).expect("the walk waits for the answer");
    Ok(())
  }
}

/// Starts a system with both definitions, and looks at the dispatcher through an actor.
fn start(application: &Definition, module: &Definition, place: SizesIn) -> Outcome {
  let (application, configured) = application.split(place);
  let made = Made::default();
  let watcher = Arc::new(Watcher::default());
  let default_factory = NotingFactory::shared(Maker::Default, &made);
  let own = application.table(Maker::Application, &made, &watcher).with_executor(
    DEFAULT_DISPATCHER_ID,
    default_factory,
    Throughput::new(5),
  );
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(own)
    .with_setup(configured)
    .with_setup(ModuleSetup(module.table(Maker::Module, &made, &watcher)));
  let mut system = match ActorSystem::try_with_setup(SYSTEM, Arc::new(ChannelBoundary::new()), setup) {
    | Ok(system) => system,
    | Err(refused) => {
      assert!(refused.to_string().contains(REFUSAL), "another refusal than the model has: {refused}");
      return Outcome::Refused;
    },
  };
  let outcome = if system.lookup_dispatcher(DISPATCHER).is_ok() {
    let (answers, answer) = mpsc::channel();
    let props = Props::new(move || Echo(answers.clone())).with_dispatcher(DISPATCHER);
    system.actor_of(props).tell("ping", system.dead_letters());
    answer.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).expect("the actor answers");
    let made = made.lock().expect("executors");
    let [running] = made.as_slice() else { panic!("one actor needs one executor, not {made:?}") };
    Outcome::Runs(Running { watched: watcher.0.load(Ordering::SeqCst), ..*running })
  } else {
    Outcome::NotConfigured
  };
  drop(system.terminate());
  system.run_until_idle();
  outcome
}

/// The registrations of the application and the module at one start, and whether the
/// application configures the dispatcher.
type Case = (Registration, Registration, bool);

struct ModuleDispatchers {
  place: SizesIn,
  trail: Rc<RefCell<Trail>>,
  started: Rc<RefCell<BTreeSet<Case>>>,
  application: Definition,
  module: Definition,
  outcome: Outcome,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

impl ModuleDispatchers {
  fn clear(&mut self) {
    (self.application, self.module) = (Definition::NOTHING, Definition::NOTHING);
    self.outcome = Outcome::NotStarted;
  }
}

impl ReplayDriver for ModuleDispatchers {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["state"], ..Config::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" | "stop" => self.clear(),
      | "define" => {
        self.application = Definition {
          named: pick(step, "ownType")?,
          minimum: pick(step, "ownMinimum")?,
          maximum: pick(step, "ownMaximum")?,
          registration: pick(step, "ownRegistration")?,
        };
        self.module = Definition {
          named: pick(step, "moduleType")?,
          minimum: pick(step, "moduleMinimum")?,
          maximum: pick(step, "moduleMaximum")?,
          registration: pick(step, "moduleRegistration")?,
        };
      },
      | "start"
      | "mutantDropsModuleExecutor"
      | "mutantKeepsModuleRefusal"
      | "mutantPrefersModule"
      | "mutantHidesModuleSection" => {
        let case = (self.application.registration, self.module.registration, self.application.configures());
        self.started.borrow_mut().insert(case);
        self.outcome = start(&self.application, &self.module, self.place);
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Compared::observed(Seen { outcome: self.outcome }, &self.trail))
  }
}

impl State<ModuleDispatchers> for Compared<Seen> {
  fn from_driver(driver: &ModuleDispatchers) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for ModuleDispatchers {
  type State = Compared<Seen>;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks that take the steps of `step`, with the sizes of the application in `place`. Returns the starts that were
/// compared, and where the systems leave the model.
fn replay(step: &str, mode: ReplayMode, place: SizesIn) -> (BTreeSet<Case>, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let started = Rc::<RefCell<BTreeSet<Case>>>::default();
  let driver = ModuleDispatchers {
    place,
    trail: Rc::clone(&trail),
    started: Rc::clone(&started),
    application: Definition::NOTHING,
    module: Definition::NOTHING,
    outcome: Outcome::NotStarted,
  };
  let config = walks(SPEC, step, WALKS);
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, WALKS.0 * (WALKS.1 + 1), "{step}: every step of every walk is replayed");
  (started.take(), differences)
}

fn assert_matches_the_model(mode: ReplayMode, place: SizesIn) {
  let (started, differences) = replay("step", mode, place);
  assert!(differences.is_empty(), "the system left the model with the sizes in {place:?}: {differences:#?}");
  let pairs: BTreeSet<_> = started.iter().map(|(own, module, _)| (*own, *module)).collect();
  assert_eq!(pairs.len(), 25, "each registration of one side meets each of the other: {pairs:?}");
  for module in [Registration::Plain, Registration::Watched, Registration::Pinned] {
    let case = (Registration::NotRegistered, module, true);
    assert!(started.contains(&case), "no start has an application that only configures the dispatcher: {case:?}");
  }
}

/// The ways in which a walk may leave a broken model. Each is every field that differs then, with its
/// value in the model and its value in the system.
type Ways<'a> = &'a [&'a [(&'static str, &'a str, &'a str)]];

/// Each broken precedence parts from the system at its own step alone, in the fields
/// that it breaks: a field, its value in the model, and its value in the system.
fn assert_rejects_each_mutant(mode: ReplayMode, place: SizesIn) {
  let (shared, pinned) = ("SharedThreads", "OneThreadPerActor");
  let to_pinned = ("threads", shared, pinned);
  let to_shared = ("threads", pinned, shared);
  let no_minimum = |model: &'static str| ("minimum", model, "NoSize");
  let no_maximum = |model: &'static str| ("maximum", model, "NoSize");
  let watched = ("watched", "false", "true");
  let after = |action: &str, found: Ways<'_>| -> Differences {
    found.iter().flat_map(|found| differences_after(action, found)).collect()
  };
  // The maker differs in every walk. The rest depends on what the lost executor was given.
  let maker = ("maker", "Default", "Module");
  let (three, five) = ("Size(3)", "Size(5)");
  let dropped = after(
    "mutantDropsModuleExecutor",
    &[
      &[maker],
      &[maker, to_shared],
      &[maker, to_shared, watched],
      &[maker, no_minimum(three)],
      &[maker, no_minimum(three), watched],
      &[maker, no_minimum(five), watched],
      &[maker, no_maximum(three)],
      &[maker, no_maximum(three), watched],
      &[maker, no_maximum(three), no_minimum(three)],
      &[maker, no_maximum(three), no_minimum(three), watched],
      &[maker, no_maximum(three), no_minimum(five), to_pinned],
      &[maker, no_maximum(three), no_minimum(five), watched],
      &[maker, no_maximum(five), no_minimum(three)],
      &[maker, no_maximum(five), no_minimum(three), to_pinned],
      &[maker, no_maximum(five), no_minimum(five)],
      &[maker, no_maximum(five), no_minimum(five), to_pinned],
    ],
  );
  let refused = [(shared, "false"), (shared, "true"), (pinned, "false")].map(|(threads, watched)| {
    [
      ("outcome", "Refused", "Runs"),
      ("maker", "-", "Application"),
      ("threads", "-", threads),
      ("minimum", "-", "NoSize"),
      ("maximum", "-", "NoSize"),
      ("watched", "-", watched),
    ]
  });
  let refused = refused.iter().flat_map(|found| differences_after("mutantKeepsModuleRefusal", found)).collect();
  let preferred = after(
    "mutantPrefersModule",
    &[
      &[("maximum", five, three)],
      &[("minimum", five, three)],
      &[no_maximum(five), no_minimum(five), to_pinned],
      &[no_minimum(five), to_pinned],
      &[("minimum", "NoSize", five), to_shared],
    ],
  );
  let hidden = after(
    "mutantHidesModuleSection",
    &[&[("maximum", "NoSize", five)], &[("minimum", "NoSize", five)], &[no_minimum(three), to_pinned]],
  );
  for (walk, expected) in [
    ("mutantStepDropsModuleExecutor", dropped),
    ("mutantStepKeepsModuleRefusal", refused),
    ("mutantStepPrefersModule", preferred),
    ("mutantStepHidesModuleSection", hidden),
  ] {
    let differences = replay(walk, mode, place).1;
    assert_eq!(
      differences, expected,
      "{walk}, sizes in {place:?}: the action and the fields in which the system differs"
    );
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn module_dispatchers_match_quint_spec() {
  for place in BOTH_PLACES {
    assert_matches_the_model(mode_of_the_run(), place);
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn module_dispatchers_reject_each_mutant() {
  for place in BOTH_PLACES {
    assert_rejects_each_mutant(mode_of_the_run(), place);
  }
}

#[test]
fn module_dispatchers_match_cached_walks() {
  for place in BOTH_PLACES {
    assert_matches_the_model(ReplayMode::Cache, place);
  }
}

#[test]
fn module_dispatchers_reject_each_cached_mutant() {
  for place in BOTH_PLACES {
    assert_rejects_each_mutant(ReplayMode::Cache, place);
  }
}
