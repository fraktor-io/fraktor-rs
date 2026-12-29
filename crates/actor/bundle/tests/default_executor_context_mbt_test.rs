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

//! Replays `default_executor_context_contract.qnt`: which dispatchers run on
//! the execution context that a system was given, and which cannot be configured.
//!
//! Each walk makes a system from the setup that the model chose. A thread that
//! has run a message says by its name whose it is: the given context names its
//! threads itself, and a dispatcher names those of its own executor. A system
//! that does not start and a dispatcher that takes no actor say why.

mod support {
  mod no_catcher_boundary;

  pub(super) use no_catcher_boundary::NoCatcherBoundary;
}

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  io, mem,
  num::NonZeroUsize,
  rc::Rc,
  result,
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    dispatch_settings::DispatchSettings,
    error::{ActorCreationError, ConfigurationError},
    scheduler::TaskExecutor,
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Message,
};
use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  ExecutionFailure,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};
use support::NoCatcherBoundary;

const SPEC: &str = "../kernel/specs/interface/default_executor_context_contract.qnt";
const MAIN: &str = "default_executor_context_contract";
const SYSTEM: &str = "DefaultExecutorContext";
const CONTEXT: &str = "given-context";
const WORKER: &str = "worker";
/// What an alias of the default dispatcher leads to.
const TARGET: &str = "target";
/// What a dispatcher says whose executor nothing makes.
const UNAVAILABLE: &str = "Cannot instantiate ExecutorServiceConfigurator";
/// The dispatchers by their names in the model.
const DISPATCHERS: [(&str, &str); 3] =
  [("default", DEFAULT_DISPATCHER_ID), ("internal", INTERNAL_DISPATCHER_ID), (WORKER, WORKER)];

/// The given context. It runs each task on a thread of its own name.
struct NamedThreads;

impl TaskExecutor for NamedThreads {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> result::Result<(), ExecutionFailure> {
    drop(thread::Builder::new().name(CONTEXT.into()).spawn(task).expect("a thread of the context"));
    Ok(())
  }
}

struct Job;

/// Answers with the name of the thread that runs it.
struct Reporter(Sender<String>);

impl Actor for Reporter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<Job>() {
      self.0.send(thread::current().name().unwrap_or_default().into()).expect("the scene listens");
    }
    Ok(())
  }
}

/// The ways to make a system that the model does not tell apart. Each comes with
/// one way to register a configurator for the default dispatcher.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Variant {
  /// `Dispatchers::with_executor` registers what makes the executor of a
  /// dispatcher that names one. A registered default dispatcher is a pinned one.
  RegisteredFactory,
  /// The platform makes that executor. A registered default dispatcher is an
  /// alias of a dispatcher with an executor of its own.
  PlatformFactory,
  /// A system without a context has no threads either, so its caller drives it. A
  /// registered default dispatcher is an alias of a pinned one.
  ByCaller,
}

const VARIANTS: [Variant; 3] = [Variant::RegisteredFactory, Variant::PlatformFactory, Variant::ByCaller];

/// What the system is given, and what makes its other executors.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Host {
  WithoutContext,
  WithContext,
  WithRegisteredDefault,
  WithoutThreads,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Section {
  #[serde(rename = "NamesNone")]
  Unset,
  #[serde(rename = "NamesDefaultExecutor")]
  DefaultExecutor,
  #[serde(rename = "NamesForkJoin")]
  ForkJoin,
}

impl Section {
  /// The settings of the section, with a small pool in place of `reference.conf`'s.
  fn settings(self) -> ExecutorSettings {
    let settings = ExecutorSettings::empty().with_parallelism_min(1).with_parallelism_max(1);
    match self {
      | Self::Unset => settings,
      | Self::DefaultExecutor => settings.with_executor(ExecutorKind::Default),
      | Self::ForkJoin => settings.with_executor(ExecutorKind::ForkJoin),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Place {
  Nowhere,
  GivenContext,
  OwnThreads,
  Refused,
  #[serde(skip)]
  ByHand,
}

impl Place {
  /// Without a context and threads, a caller drives the mailboxes that would use
  /// the threads of a dispatcher.
  fn by_hand(self, is_driven: bool) -> Self {
    if is_driven && self == Self::OwnThreads {
      Self::ByHand
    } else {
      self
    }
  }

  fn of_thread(name: &str) -> Self {
    if name == CONTEXT {
      return Self::GivenContext;
    }
    assert!(name.starts_with(&format!("{SYSTEM}-")), "{name:?} is a thread of a dispatcher");
    Self::OwnThreads
  }
}

/// Registers a configurator for the default dispatcher, as `variant` does it.
fn register_default(
  variant: Variant,
  dispatchers: Dispatchers,
  settings: &mut DispatchSettings,
  section: ExecutorSettings,
) -> Dispatchers {
  let factory = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::MIN));
  if variant == Variant::RegisteredFactory {
    return dispatchers.with_pinned(DEFAULT_DISPATCHER_ID, factory);
  }
  settings.alias_dispatcher(DEFAULT_DISPATCHER_ID, TARGET);
  let dispatchers = dispatchers.with_executor_settings(TARGET, section);
  match variant {
    | Variant::PlatformFactory => dispatchers.with_executor(TARGET, factory, Throughput::new(5)),
    | _ => dispatchers.with_pinned(TARGET, factory),
  }
}

struct Scene {
  /// The system, unless it did not start.
  system: Option<ActorSystem>,
  is_driven: bool,
  threads: (Sender<String>, Receiver<String>),
  ran: BTreeMap<String, Place>,
}

impl Scene {
  fn new(variant: Variant, step: &dyn StepView) -> Result<Self> {
    let host: Host = pick(step, "host")?;
    let default = pick::<Section>(step, "default")?.settings();
    let mut settings = DispatchSettings::new();
    if pick(step, "internalIsDefault")? {
      settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
    }
    let is_driven = host == Host::WithoutContext && variant == Variant::ByCaller;
    let mut dispatchers = Dispatchers::with_defaults()
      .with_executor_settings(DEFAULT_DISPATCHER_ID, default)
      .with_executor_settings(WORKER, pick::<Section>(step, "worker")?.settings());
    if host == Host::WithRegisteredDefault {
      dispatchers = register_default(variant, dispatchers, &mut settings, default);
    }
    // Without an executor and a context, a caller drives the system of a `ChannelBoundary`.
    if (host == Host::WithContext && variant == Variant::RegisteredFactory)
      || (host == Host::WithoutContext && !is_driven)
    {
      let factory = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::MIN));
      dispatchers = dispatchers.with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
    }
    let mut setup =
      ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers).with_setup(settings);
    if host != Host::WithoutContext {
      setup = setup.with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(NamedThreads)));
    }
    let boundary: Arc<dyn ShardBoundary> = if is_driven || host == Host::WithoutThreads {
      Arc::new(NoCatcherBoundary::new())
    } else {
      Arc::new(ChannelBoundary::new())
    };
    let system = started(ActorSystem::try_with_setup(SYSTEM, boundary, setup));
    let place = if system.is_some() { Place::Nowhere } else { Place::Refused };
    Ok(Self {
      system,
      is_driven,
      threads: mpsc::channel(),
      ran: DISPATCHERS.map(|(name, _)| (name.into(), place)).into(),
    })
  }

  fn tell(&mut self, dispatcher: &str) {
    let place = self.place_of_an_actor(dispatcher);
    self.ran.insert(dispatcher.into(), place);
  }

  /// Returns where a new actor of `dispatcher` handles a message.
  fn place_of_an_actor(&mut self, dispatcher: &str) -> Place {
    let (_, id) = DISPATCHERS.into_iter().find(|(name, _)| *name == dispatcher).expect("a dispatcher of the model");
    let Some(system) = self.system.as_mut() else {
      return Place::Refused;
    };
    let threads = self.threads.0.clone();
    let spawned = system.try_actor_of(Props::new(move || Reporter(threads.clone())).with_dispatcher(id), None);
    let actor = match spawned {
      | Ok(actor) => actor,
      | Err(error) => return refused(id, &error),
    };
    actor.tell(Job, actor.no_sender());
    let time = TestTimeFactor::from_env();
    let wait = time.dilated(Duration::from_secs(10));
    if !self.is_driven {
      let name = self.threads.1.recv_timeout(wait);
      return Place::of_thread(&name.unwrap_or_else(|_| panic!("no executor ran the actor of {dispatcher}")));
    }
    // Either the guardian or the actor may need a turn on the caller.
    let deadline = Instant::now() + wait;
    let interval = time.dilated(Duration::from_millis(2));
    let name = loop {
      system.run_until_idle();
      if let Ok(name) = self.threads.1.recv_timeout(interval) {
        break name;
      }
      assert!(Instant::now() < deadline, "{dispatcher} did not run");
    };
    if name != thread::current().name().unwrap_or_default() {
      return Place::of_thread(&name);
    }
    assert!(!system.downgrade().dispatcher_has_executor(id), "{id} ran on the caller despite an executor");
    Place::ByHand
  }
}

/// Returns the system, or `None` when nothing makes an executor that it needs to start.
fn started(system: result::Result<ActorSystem, ConfigurationError>) -> Option<ActorSystem> {
  system.map_err(|error| assert!(error.to_string().contains(UNAVAILABLE), "the system did not start: {error}")).ok()
}

/// The dispatcher `id` takes no actor, because nothing makes its executor.
fn refused(id: &str, error: &ActorCreationError) -> Place {
  let text = format!("{error:?}");
  assert!(text.contains(UNAVAILABLE) && text.contains(id), "{id} refused an actor: {text}");
  Place::Refused
}

impl Drop for Scene {
  fn drop(&mut self) {
    if let Some(system) = &mut self.system {
      system.terminate_and_run();
    }
  }
}

#[derive(Debug, Default)]
struct Log {
  actions: BTreeSet<String>,
  action: String,
  /// Whether the walk under way has differed.
  differs: bool,
  /// The first difference of each walk that has one: action, dispatcher, model and kernel.
  differences: Vec<(String, String, Place, Place)>,
}

#[derive(Debug, Deserialize)]
struct View {
  ran: BTreeMap<String, Place>,
}

#[derive(Debug, Deserialize)]
struct Observed {
  state: View,
  /// Whether the caller drives the system of the walk.
  #[serde(skip)]
  is_driven: bool,
  /// Set in what the kernel shows, not in a state of the model.
  #[serde(skip)]
  log: Option<Rc<RefCell<Log>>>,
}

impl PartialEq for Observed {
  /// Notes the first difference of a walk and lets the replay go on, so that
  /// the test can name it.
  fn eq(&self, other: &Self) -> bool {
    let (model, kernel) = if self.log.is_none() { (self, other) } else { (other, self) };
    let mut log = kernel.log.as_ref().expect("the kernel's side has the log").borrow_mut();
    if log.differs {
      return true;
    }
    assert!(model.state.ran.keys().eq(kernel.state.ran.keys()), "the model and the replay have the same dispatchers");
    let is_driven = kernel.is_driven;
    let changed = model.state.ran.iter().find(|(name, place)| kernel.state.ran[*name] != place.by_hand(is_driven));
    if let Some((name, place)) = changed {
      let difference = (log.action.clone(), name.clone(), place.by_hand(is_driven), kernel.state.ran[name]);
      log.differs = true;
      log.differences.push(difference);
    }
    true
  }
}

struct ContextDriver {
  variant: Variant,
  scene: Option<Scene>,
  log: Rc<RefCell<Log>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for ContextDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut log = self.log.borrow_mut();
    log.actions.insert(action.into());
    log.action = action.into();
    if action == "init" {
      log.differs = false;
      drop(mem::take(&mut self.scene));
      self.scene = Some(Scene::new(self.variant, step)?);
      return Ok(());
    }
    // The model and the kernel have gone separate ways.
    if log.differs {
      return Ok(());
    }
    let dispatcher = match action {
      | "tellDefault" | "mutantTellIgnoresTheExecutor" | "mutantTellStartsOnTheContext" => "default",
      | "tellInternal" => "internal",
      | "tellWorker"
      | "mutantTellInheritsTheContext"
      | "mutantTellForgetsTheContext"
      | "mutantTellFollowsTheRegistration"
      | "mutantTellFallsBackToTheContext" => WORKER,
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    };
    self.scene.as_mut().expect("a walk begins with a scene").tell(dispatcher);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ContextDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<ContextDriver> for Observed {
  fn from_driver(driver: &ContextDriver) -> Result<Self> {
    let scene = driver.scene.as_ref().expect("a walk begins with a scene");
    let state = View { ran: scene.ran.clone() };
    Ok(Self { state, is_driven: scene.is_driven, log: Some(Rc::clone(&driver.log)) })
  }
}

/// Plays walks by `step` on the kernel, as `mode` gets them.
fn replay(mode: ReplayMode, variant: Variant, step: &str, samples: usize) -> Log {
  let log = Rc::default();
  let driver = ContextDriver { variant, scene: None, log: Rc::clone(&log) };
  let config = Config {
    test_name: format!("{MAIN} {step}"),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some(MAIN.into()),
      init: Some("init".into()),
      step: Some(step.into()),
      max_samples: Some(samples),
      max_steps: Some(5),
      seed: "0x602".into(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  Rc::into_inner(log).expect("the replay has ended").into_inner()
}

fn matches_the_spec(mode: ReplayMode) {
  for variant in VARIANTS {
    let log = replay(mode, variant, "step", 200);
    assert_eq!(log.differences, [], "{variant:?}");
    let actions = ["init", "tellDefault", "tellInternal", "tellWorker"];
    assert_eq!(log.actions, actions.map(String::from).into(), "the walks take every action");
  }
}

/// Each broken rule puts the actors of one dispatcher somewhere else than the kernel does.
/// Few setups let the last one happen, so it takes more walks.
fn rejects_each_mutant(mode: ReplayMode) {
  use Place::{GivenContext, OwnThreads, Refused};
  for (step, action, dispatcher, model, kernel, samples) in [
    ("mutantStepIgnoresTheExecutor", "mutantTellIgnoresTheExecutor", "default", GivenContext, OwnThreads, 100),
    ("mutantStepInheritsTheContext", "mutantTellInheritsTheContext", WORKER, GivenContext, OwnThreads, 100),
    ("mutantStepForgetsTheContext", "mutantTellForgetsTheContext", WORKER, OwnThreads, GivenContext, 100),
    ("mutantStepFollowsTheRegistration", "mutantTellFollowsTheRegistration", WORKER, OwnThreads, GivenContext, 100),
    ("mutantStepStartsOnTheContext", "mutantTellStartsOnTheContext", "default", GivenContext, Refused, 100),
    ("mutantStepFallsBackToTheContext", "mutantTellFallsBackToTheContext", WORKER, GivenContext, Refused, 400),
  ] {
    for variant in VARIANTS {
      let log = replay(mode, variant, step, samples);
      assert!(!log.differences.is_empty(), "no walk of {step} broke the contract at {action} for {dispatcher}");
      let expected = (action.to_string(), dispatcher.to_string(), model, kernel);
      for difference in log.differences {
        assert_eq!(
          difference, expected,
          "{step}: the action, the dispatcher, and where the model and the kernel run it"
        );
      }
    }
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn default_executor_context_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn default_executor_context_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn default_executor_context_matches_the_recorded_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn default_executor_context_rejects_the_recorded_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
