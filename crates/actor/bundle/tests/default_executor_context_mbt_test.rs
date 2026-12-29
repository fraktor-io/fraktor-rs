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
//! the execution context that a system was given.
//!
//! Each walk makes a system from the setup that the model chose. A thread that
//! has run a message says by its name whose it is: the given context names its
//! threads itself, and a dispatcher names those of its own executor.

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

/// What makes the executor of a dispatcher that names one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Factory {
  /// `Dispatchers::with_executor` registers one for the default dispatcher.
  Registered,
  /// Nothing is registered, so the platform makes it.
  OfPlatform,
  /// The boundary has no threads and the setup registers no factory.
  Unavailable,
}

const FACTORIES: [Factory; 3] = [Factory::Registered, Factory::OfPlatform, Factory::Unavailable];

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
  #[serde(skip)]
  ByHand,
}

impl Place {
  /// Without a thread factory, a caller drives mailboxes that would use
  /// dispatcher threads. The given context is still available.
  fn on_host(self, factory: Factory) -> Self {
    match (self, factory) {
      | (Self::OwnThreads, Factory::Unavailable) => Self::ByHand,
      | _ => self,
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

struct Scene {
  system: ActorSystem,
  factory: Factory,
  threads: (Sender<String>, Receiver<String>),
  ran: BTreeMap<String, Place>,
}

impl Scene {
  fn new(factory: Factory, step: &dyn StepView) -> Result<Self> {
    let given: bool = pick(step, "given")?;
    let mut dispatchers = Dispatchers::with_defaults()
      .with_executor_settings(DEFAULT_DISPATCHER_ID, pick::<Section>(step, "default")?.settings())
      .with_executor_settings(WORKER, pick::<Section>(step, "worker")?.settings());
    // Without an executor and a context, a caller drives the system of a `ChannelBoundary`.
    if factory == Factory::Registered || (factory == Factory::OfPlatform && !given) {
      let factory = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::MIN));
      dispatchers = dispatchers.with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
    }
    let mut settings = DispatchSettings::new();
    if pick(step, "internalIsDefault")? {
      settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
    }
    let mut setup =
      ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers).with_setup(settings);
    if given {
      setup = setup.with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(NamedThreads)));
    }
    let boundary: Arc<dyn ShardBoundary> = match factory {
      | Factory::Unavailable => Arc::new(NoCatcherBoundary::new()),
      | _ => Arc::new(ChannelBoundary::new()),
    };
    Ok(Self {
      system: ActorSystem::with_setup(SYSTEM, boundary, setup),
      factory,
      threads: mpsc::channel(),
      ran: DISPATCHERS.map(|(name, _)| (name.into(), Place::Nowhere)).into(),
    })
  }

  fn tell(&mut self, dispatcher: &str) {
    let (_, id) = DISPATCHERS.into_iter().find(|(name, _)| *name == dispatcher).expect("a dispatcher of the model");
    let threads = self.threads.0.clone();
    let actor = self.system.actor_of(Props::new(move || Reporter(threads.clone())).with_dispatcher(id));
    actor.tell(Job, actor.no_sender());
    let time = TestTimeFactor::from_env();
    let wait = time.dilated(Duration::from_secs(10));
    let name = if self.factory == Factory::Unavailable {
      // Either the guardian or the actor may need a turn on the caller.
      let deadline = Instant::now() + wait;
      let interval = time.dilated(Duration::from_millis(2));
      loop {
        self.system.run_until_idle();
        if let Ok(name) = self.threads.1.recv_timeout(interval) {
          break name;
        }
        assert!(Instant::now() < deadline, "{dispatcher} did not run");
      }
    } else {
      self.threads.1.recv_timeout(wait).expect("the actor ran on its executor")
    };
    let place = if self.factory == Factory::Unavailable && name == thread::current().name().unwrap_or_default() {
      assert!(!self.system.downgrade().dispatcher_has_executor(id), "{id} ran on the caller despite an executor");
      Place::ByHand
    } else {
      Place::of_thread(&name)
    };
    self.ran.insert(dispatcher.into(), place);
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    self.system.terminate_and_run();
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
  #[serde(skip)]
  factory: Option<Factory>,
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
    let factory = kernel.factory.expect("the kernel's factory");
    let changed = model.state.ran.iter().find(|(name, place)| kernel.state.ran[*name] != place.on_host(factory));
    if let Some((name, place)) = changed {
      let difference = (log.action.clone(), name.clone(), place.on_host(factory), kernel.state.ran[name]);
      log.differs = true;
      log.differences.push(difference);
    }
    true
  }
}

struct ContextDriver {
  factory: Factory,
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
      self.scene = Some(Scene::new(self.factory, step)?);
      return Ok(());
    }
    // The model and the kernel have gone separate ways.
    if log.differs {
      return Ok(());
    }
    let dispatcher = match action {
      | "tellDefault" | "mutantTellIgnoresTheExecutor" => "default",
      | "tellInternal" => "internal",
      | "tellWorker" | "mutantTellInheritsTheContext" | "mutantTellForgetsTheContext" => WORKER,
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
    let ran = driver.scene.as_ref().expect("a walk begins with a scene").ran.clone();
    Ok(Self { state: View { ran }, factory: Some(driver.factory), log: Some(Rc::clone(&driver.log)) })
  }
}

/// Plays walks by `step` on the kernel, as `mode` gets them.
fn replay(mode: ReplayMode, factory: Factory, step: &str, samples: usize) -> Log {
  let log = Rc::default();
  let driver = ContextDriver { factory, scene: None, log: Rc::clone(&log) };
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
  for factory in FACTORIES {
    let log = replay(mode, factory, "step", 100);
    assert_eq!(log.differences, [], "{factory:?}");
    let actions = ["init", "tellDefault", "tellInternal", "tellWorker"];
    assert_eq!(log.actions, actions.map(String::from).into(), "the walks take every action");
  }
}

/// Each broken rule puts the actors of one dispatcher somewhere else than the kernel does.
fn rejects_each_mutant(mode: ReplayMode) {
  for (step, action, dispatcher, model, kernel) in [
    ("mutantStepIgnoresTheExecutor", "mutantTellIgnoresTheExecutor", "default", Place::GivenContext, Place::OwnThreads),
    ("mutantStepInheritsTheContext", "mutantTellInheritsTheContext", WORKER, Place::GivenContext, Place::OwnThreads),
    ("mutantStepForgetsTheContext", "mutantTellForgetsTheContext", WORKER, Place::OwnThreads, Place::GivenContext),
  ] {
    for factory in FACTORIES {
      let log = replay(mode, factory, step, 30);
      assert!(!log.differences.is_empty(), "no walk of {step} broke the contract at {action} for {dispatcher}");
      let expected = (action.to_string(), dispatcher.to_string(), model.on_host(factory), kernel.on_host(factory));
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
