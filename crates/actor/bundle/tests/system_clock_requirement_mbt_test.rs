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

//! Replays the walks of `../kernel/specs/impl/system_clock_requirement_impl.qnt` on
//! real actor systems (#3053).
//!
//! Each walk keeps one boundary, whose clock it switches on and off between two
//! systems. The platform offers threads and something to wait on in every state, so
//! a start that asks for the clock too late starts the thread of the scheduler.

mod support {
  mod idle_scheduler;

  pub(super) use idle_scheduler::IdleScheduler;
}

use std::{
  cell::RefCell,
  collections::BTreeSet,
  fmt, io, mem,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  thread::{Builder, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    setup::{ActorSystemSetup, ClockSetup, SchedulerSetup},
  },
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::{
  thread::{NoThread, ThreadSpawner},
  Clock, WakeSignal,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{Deserialize, Deserializer};
use support::IdleScheduler;

const SPEC: &str = "../kernel/specs/impl/system_clock_requirement_impl.qnt";
const SEED: &str = "0x3053";
const SAMPLES: usize = 30;
const STEPS: usize = 12;
const MISSING_CLOCK: &str = "unable to create the actor system: it has no monotonic clock";

struct RunningClock(Instant);

impl Clock for RunningClock {
  fn monotonic(&self) -> Duration {
    self.0.elapsed()
  }
}

/// Starts threads of the standard library and keeps their handles.
#[derive(Default)]
struct KeptThreads(Mutex<Vec<JoinHandle<()>>>);

impl KeptThreads {
  fn count(&self) -> usize {
    self.0.lock().expect("threads").len()
  }

  /// Waits for the end of every thread. A thread that panicked fails the replay.
  fn join(&self) {
    let threads = mem::take(&mut *self.0.lock().expect("threads"));
    for thread in threads {
      thread.join().expect("a thread of the system ends without a panic");
    }
  }
}

impl ThreadSpawner for KeptThreads {
  fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    let thread = Builder::new().name(name.to_owned()).spawn(task).map_err(|error| NoThread::new(Box::new(error)))?;
    self.0.lock().expect("threads").push(thread);
    Ok(())
  }
}

/// A platform with threads, whose clock the walk switches on and off.
struct SwitchedClockBoundary {
  channel: ChannelBoundary,
  has_clock: AtomicBool,
  threads: Arc<KeptThreads>,
}

impl ShardBoundary for SwitchedClockBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.has_clock.load(Ordering::SeqCst).then(|| self.channel.monotonic_time()).flatten()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::<KeptThreads>::clone(&self.threads))
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.channel.wake_signal()
  }

  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.channel.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.channel.has_pending()
  }

  // One boundary serves every system of a walk, so its channel stays open.
  fn close(&self) {}
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum ClockSource {
  BoundaryClock,
  ClockSetup,
  SchedulerSetup,
}

/// What the caller has: nothing yet, a system, or the error.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Phase {
  NoSystem,
  Running,
  Failed,
}

/// What the caller sees: some fields of `State` in the model.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  sources: BTreeSet<ClockSource>,
  system: Phase,
  threads: usize,
  is_held: bool,
}

impl Seen {
  fn differences(&self, system: &Self) -> Vec<&'static str> {
    [
      ("sources", self.sources == system.sources),
      ("system", self.system == system.system),
      ("threads", self.threads == system.threads),
      ("isHeld", self.is_held == system.is_held),
    ]
    .into_iter()
    .filter_map(|(field, agrees)| (!agrees).then_some(field))
    .collect()
  }
}

struct World {
  boundary: Arc<SwitchedClockBoundary>,
  threads: Arc<KeptThreads>,
  sources: BTreeSet<ClockSource>,
  phase: Phase,
  system: Option<ActorSystem>,
}

impl World {
  fn new() -> Self {
    let threads = Arc::<KeptThreads>::default();
    let boundary = Arc::new(SwitchedClockBoundary {
      channel: ChannelBoundary::new(),
      has_clock: AtomicBool::new(false),
      threads: Arc::clone(&threads),
    });
    Self { boundary, threads, sources: BTreeSet::new(), phase: Phase::NoSystem, system: None }
  }

  fn setup(&self) -> ActorSystemSetup {
    let mut setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites());
    if self.sources.contains(&ClockSource::ClockSetup) {
      setup = setup.with_setup(ClockSetup::new(Arc::new(RunningClock(Instant::now()))));
    }
    if self.sources.contains(&ClockSource::SchedulerSetup) {
      let scheduler = IdleScheduler::setup();
      setup = setup.with_setup(scheduler.get::<SchedulerSetup>().expect("the setup of a scheduler").clone());
    }
    setup
  }

  fn create(&mut self) {
    let boundary: Arc<dyn ShardBoundary> = Arc::<SwitchedClockBoundary>::clone(&self.boundary);
    self.phase = match ActorSystem::try_with_setup("clock-requirement", boundary, self.setup()) {
      | Ok(system) => {
        self.system = Some(system);
        Phase::Running
      },
      | Err(refused) => {
        let message = refused.to_string();
        assert!(message.starts_with(MISSING_CLOCK), "the error does not name the clock: {message}");
        Phase::Failed
      },
    };
  }

  fn release(&mut self) {
    if let Some(mut system) = self.system.take() {
      drop(system.terminate());
      system.run_until_idle();
    }
    self.threads.join();
    self.phase = Phase::NoSystem;
  }

  fn apply(&mut self, action: &str, step: &dyn StepView) -> ReplayResult {
    match action {
      | "configure" => {
        let picked = step.nondet_pick("sources").ok_or_else(|| io::Error::other("`configure` picks no `sources`"))?;
        self.sources = BTreeSet::deserialize(picked.clone())?;
        self.boundary.has_clock.store(self.sources.contains(&ClockSource::BoundaryClock), Ordering::SeqCst);
        self.phase = Phase::NoSystem;
      },
      | "create"
      | "mutantCreateWithoutClock"
      | "mutantCreateAsksTheBoundaryAlone"
      | "mutantRefusalLeavesTheThread"
      | "mutantRefusalHoldsTheBoundary" => self.create(),
      | "release" => self.release(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn seen(&self) -> Seen {
    Seen {
      sources: self.sources.clone(),
      system: self.phase,
      threads: self.threads.count(),
      is_held: Arc::strong_count(&self.boundary) > 1,
    }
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

/// The walks of one replay, each compared with a boundary of its own up to its
/// first divergence.
#[derive(Default)]
struct Walks {
  current: Option<World>,
  started: usize,
  step: usize,
  action: String,
  /// The actions compared, with what the caller had after each.
  compared: BTreeSet<(String, String)>,
  /// The sources with which a creation was compared.
  created_with: BTreeSet<BTreeSet<ClockSource>>,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, step: &dyn StepView) -> ReplayResult {
    self.action = step.action_taken().to_owned();
    if self.action == "init" {
      self.started += 1;
      self.step = 0;
      self.current = Some(World::new());
      return Ok(());
    }
    self.step += 1;
    self.current.as_mut().map_or(Ok(()), |world| world.apply(&self.action, step))
  }

  fn compare(&mut self, model: &Seen) {
    let Some(system) = self.current.as_ref().map(World::seen) else { return };
    self.compared.insert((self.action.clone(), format!("{:?}", system.system)));
    if self.action == "create" {
      self.created_with.insert(system.sources.clone());
    }
    let fields = model.differences(&system);
    if !fields.is_empty() {
      self.current = None;
      let action = self.action.clone();
      self.divergences.push(Divergence { step: self.step, action, fields, model: model.clone(), system });
    }
  }
}

struct ClockDriver(Rc<RefCell<Walks>>);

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

impl State<ClockDriver> for Compared {
  fn from_driver(driver: &ClockDriver) -> ReplayResult<Self> {
    Ok(Self::Walks(WalksHandle(Rc::clone(&driver.0))))
  }
}

impl ReplayDriver for ClockDriver {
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

impl Driver for ClockDriver {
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
      main: Some("system_clock_requirement_impl".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = ClockDriver(Rc::clone(&walks));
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
  let compared: Vec<_> = walks.compared.iter().map(|(action, phase)| (action.as_str(), phase.as_str())).collect();
  let expected = [
    ("configure", "NoSystem"),
    ("create", "Failed"),
    ("create", "Running"),
    ("init", "NoSystem"),
    ("release", "NoSystem"),
  ];
  assert_eq!(compared, expected, "every action is compared, and a creation with both ends");
  assert_eq!(walks.created_with.len(), 8, "a creation is compared for each set of sources: {:?}", walks.created_with);
}

/// Each broken creation parts from the system at its own step, in the field that it
/// breaks.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (walk, action, broken) in [
    ("mutantStepCreateWithoutClock", "mutantCreateWithoutClock", vec!["system", "threads", "isHeld"]),
    ("mutantStepCreateAsksTheBoundaryAlone", "mutantCreateAsksTheBoundaryAlone", vec!["system", "isHeld"]),
    ("mutantStepRefusalLeavesTheThread", "mutantRefusalLeavesTheThread", vec!["threads"]),
    ("mutantStepRefusalHoldsTheBoundary", "mutantRefusalHoldsTheBoundary", vec!["isHeld"]),
  ] {
    let walks = replay(walk, mode);
    assert!(!walks.divergences.is_empty(), "{walk}: no walk takes `{action}`");
    for Divergence { step, action: at, fields, model, system } in &walks.divergences {
      assert_eq!(at, action, "{walk}, step {step}: the action at which {model:?} parts from {system:?}");
      // A system with the default scheduler has its thread as well.
      let mut expected = broken.clone();
      if action == "mutantCreateAsksTheBoundaryAlone" && !model.sources.contains(&ClockSource::SchedulerSetup) {
        expected.insert(1, "threads");
      }
      assert_eq!(fields, &expected, "{walk}, step {step}: the fields in which {model:?} differs from {system:?}");
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_clock_requirement_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_clock_requirement_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn system_clock_requirement_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn system_clock_requirement_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
