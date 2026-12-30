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

//! Replays `../kernel/specs/boundary/scheduler_thread_start_boundary.qnt` on real actor
//! systems (#3601).
//!
//! A runtime of the test brings the platform of each scene, and leaves the time to the
//! caller as `ManualRuntimeSetup::with_clock` does. Its spawner notes the name of every
//! thread that it starts. So the replay sees whether the scheduler of the system, and the
//! dedicated one of an extension, have started theirs.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fmt;
use std::io;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::StdThreadSpawner;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogPublisher};
use fraktor_actor_kernel::kernel::actor::scheduler::extension::ExtensionScheduler;
use fraktor_actor_kernel::kernel::actor::scheduler::Scheduler as _;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup, Setup};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_kernel::kernel::runtime_setup::{PreparedBoundary, RuntimeSource};
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/boundary/scheduler_thread_start_boundary.qnt";
const SEED: &str = "0x3601";
const SAMPLES: usize = 100;
const STEPS: usize = 12;

const SYSTEM: &str = "SchedulerThreadStart";
/// The threads of the two schedulers have names that begin so.
const SYSTEM_THREAD: &str = "SchedulerThreadStart-scheduler";
const EXTENSION_THREAD: &str = "SchedulerThreadStart-extension";
/// The extension ticks more often than the system, so its scheduler is a dedicated one.
const SYSTEM_TICK: Duration = Duration::from_millis(100);
const EXTENSION_TICK: Duration = Duration::from_millis(20);

/// The clock of an application. It stands still.
struct StoppedClock;

impl Clock for StoppedClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

/// Starts real threads, and notes their names.
#[derive(Default)]
struct NotedThreads(Mutex<Vec<String>>);

impl fmt::Debug for NotedThreads {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("NotedThreads")
  }
}

impl NotedThreads {
  fn has_started(&self, prefix: &str) -> bool {
    self.0.lock().expect("names").iter().any(|name| name.starts_with(prefix))
  }
}

impl ThreadSpawner for NotedThreads {
  fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    self.0.lock().expect("names").push(name.to_owned());
    StdThreadSpawner.spawn(name, task)
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum SceneClock {
  OfPlatform,
  OfApplication,
  Both,
}

/// What the start of a system finds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Scene {
  threads: bool,
  caller_keeps_time: bool,
  signals: bool,
  clock: SceneClock,
}

/// The scenes of the negative controls that start a system, as the model has them.
const SIGNALS_BESIDE_THE_CALLER: Scene =
  Scene { threads: true, caller_keeps_time: true, signals: true, clock: SceneClock::Both };
const CLOCK_WITHOUT_SIGNALS: Scene =
  Scene { threads: true, caller_keeps_time: false, signals: false, clock: SceneClock::Both };
const CLOCK_WITH_SIGNALS: Scene =
  Scene { threads: true, caller_keeps_time: false, signals: true, clock: SceneClock::OfApplication };

/// The platform of a scene. The caller runs its actors.
struct Platform {
  channel: ChannelBoundary,
  threads: Option<Arc<NotedThreads>>,
  has_clock: bool,
}

impl ShardBoundary for Platform {
  fn monotonic_time(&self) -> Option<Duration> {
    if self.has_clock {
      return self.channel.monotonic_time();
    }
    None
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    self.threads.clone().map(|threads| threads as Arc<dyn ThreadSpawner>)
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

  fn close(&self) {
    self.channel.close();
  }
}

/// The runtime of a scene.
#[derive(Debug)]
struct SceneRuntime {
  scene: Scene,
  threads: Arc<NotedThreads>,
}

impl RuntimeSource for SceneRuntime {
  fn prepare(&self, setup: ActorSystemSetup) -> Result<PreparedBoundary, ConfigurationError> {
    let platform = Platform {
      channel: ChannelBoundary::new(),
      threads: self.scene.threads.then(|| Arc::clone(&self.threads)),
      has_clock: self.scene.clock != SceneClock::OfApplication,
    };
    let prepared = PreparedBoundary::new(Arc::new(platform), setup);
    Ok(if self.scene.caller_keeps_time { prepared.without_scheduler_thread() } else { prepared })
  }
}

impl Setup for SceneRuntime {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    Some(self)
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Scheduler {
  Absent,
  OnThread,
  ByCaller,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Seen {
  system: Scheduler,
  extension: Scheduler,
}

#[derive(Clone, Debug, Deserialize)]
struct Observed {
  state: Seen,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![("system", format!("{:?}", self.state.system)), ("extension", format!("{:?}", self.state.extension))]
  }
}

/// A real system in a scene, maybe with the scheduler of an extension.
struct Bench {
  scene: Scene,
  threads: Arc<NotedThreads>,
  system: ActorSystem,
  extension: Option<ExtensionScheduler>,
}

impl Bench {
  fn start(scene: Scene) -> Self {
    let threads = Arc::<NotedThreads>::default();
    let runtime = SceneRuntime { scene, threads: Arc::clone(&threads) };
    let mut setup = ActorSystemSetup::from(runtime).with_setup(SchedulerSettings::new(SYSTEM_TICK));
    if scene.signals {
      setup = setup.with_setup(std_dispatcher_prerequisites());
    }
    if scene.clock != SceneClock::OfPlatform {
      setup = setup.with_setup(ClockSetup::new(Arc::new(StoppedClock)));
    }
    let system = ActorSystem::create_with_setup(SYSTEM, setup).expect("every scene has a clock");
    Self { scene, threads, system, extension: None }
  }

  fn extend(&mut self) {
    let log = LogPublisher::new(&self.system.event_stream(), "extension", LogClass::new(0));
    let settings = SchedulerSettings::new(EXTENSION_TICK);
    let extension = self.system.downgrade().start_extension_scheduler(settings, "extension", log);
    let extension = extension.expect("the platform refuses no thread");
    assert!(extension.is_dedicated());
    self.extension = Some(extension);
  }

  fn seen(&self) -> Seen {
    let scheduler = |prefix| if self.threads.has_started(prefix) { Scheduler::OnThread } else { Scheduler::ByCaller };
    let extension = if self.extension.is_some() { scheduler(EXTENSION_THREAD) } else { Scheduler::Absent };
    Seen { system: scheduler(SYSTEM_THREAD), extension }
  }
}

impl Drop for Bench {
  fn drop(&mut self) {
    if let Some(extension) = &self.extension {
      extension.close();
    }
  }
}

type Scenes = BTreeSet<Scene>;

struct StartDriver {
  trail: Rc<RefCell<Trail>>,
  /// The scenes in which both schedulers have started.
  scenes: Rc<RefCell<Scenes>>,
  bench: Option<Bench>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl StartDriver {
  fn start(&mut self, scene: Scene) {
    self.bench = Some(Bench::start(scene));
  }

  fn extend(&mut self) -> QuintResult {
    let bench = self.bench.as_mut().ok_or_else(|| io::Error::other("no system has started"))?;
    bench.extend();
    self.scenes.borrow_mut().insert(bench.scene);
    Ok(())
  }
}

impl State<StartDriver> for Compared<Observed> {
  fn from_driver(driver: &StartDriver) -> QuintResult<Self> {
    let nothing = Seen { system: Scheduler::Absent, extension: Scheduler::Absent };
    let state = driver.bench.as_ref().map_or(nothing, Bench::seen);
    Ok(Self::observed(Observed { state }, &driver.trail))
  }
}

impl ReplayDriver for StartDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" | "release" => self.bench = None,
      | "start" => self.start(Scene {
        threads: pick(step, "threads")?,
        caller_keeps_time: pick(step, "callerKeepsTime")?,
        signals: pick(step, "signals")?,
        clock: pick(step, "clock")?,
      }),
      | "mutantSignalsOutrankTheCaller" => self.start(SIGNALS_BESIDE_THE_CALLER),
      | "mutantThreadSleepsOnAnotherClock" => self.start(CLOCK_WITHOUT_SIGNALS),
      | "mutantClockTakesTheThread" => self.start(CLOCK_WITH_SIGNALS),
      | "extend" | "mutantExtensionOutranksTheCaller" | "mutantExtensionHasNoThread" => self.extend()?,
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for StartDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`. Returns where they differ, and the
/// scenes in which both schedulers have started.
fn replay(step: &str, mode: ReplayMode) -> (Differences, Scenes) {
  let (trail, scenes) = (Rc::<RefCell<Trail>>::default(), Rc::<RefCell<Scenes>>::default());
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("scheduler_thread_start_boundary".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = StartDriver { trail: Rc::clone(&trail), scenes: Rc::clone(&scenes), bench: None };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (_, differences) = trail.borrow().outcome();
  (differences, scenes.take())
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (differences, scenes) = replay("step", mode);
  assert_eq!(differences, Differences::new(), "the schedulers follow the model");
  assert_eq!(scenes.len(), 24, "the walks start both schedulers in every scene: {scenes:?}");
}

/// Each broken model parts from the systems at its own action, in the scheduler it changes.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let mutants = [
    ("mutantStepSignalsOutrankTheCaller", "mutantSignalsOutrankTheCaller", ("system", "OnThread", "ByCaller")),
    ("mutantStepExtensionOutranksTheCaller", "mutantExtensionOutranksTheCaller", ("extension", "OnThread", "ByCaller")),
    ("mutantStepThreadSleepsOnAnotherClock", "mutantThreadSleepsOnAnotherClock", ("system", "OnThread", "ByCaller")),
    ("mutantStepClockTakesTheThread", "mutantClockTakesTheThread", ("system", "ByCaller", "OnThread")),
    ("mutantStepExtensionHasNoThread", "mutantExtensionHasNoThread", ("extension", "ByCaller", "OnThread")),
  ];
  for (step, action, found) in mutants {
    let (differences, _) = replay(step, mode);
    assert_eq!(differences, differences_after(action, &[found]), "{step} differs after `{action}`");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scheduler_thread_start_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scheduler_thread_start_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn scheduler_thread_start_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn scheduler_thread_start_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
