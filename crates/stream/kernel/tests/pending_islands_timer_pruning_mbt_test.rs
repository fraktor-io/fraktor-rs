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

//! Replays which islands keep their timer registry when a traversal hands them over, on islands that
//! `StreamMaterializer::materialize_traversal` runs in a real actor system.

use std::{
  cell::RefCell,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::SchedulerSettings, ActorSystem},
  scheduler::{LightArrayRevolverScheduler, Scheduler},
  setup::{ActorSystemSetup, ClockSetup, SchedulerSetup},
};
use fraktor_actor_port::Clock;
use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, StageTimers, TimerHandler, TimerKey},
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  shape::InletId,
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::{MatValue, TraversalBuilder},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use support::TestTime;

mod support {
  mod test_time;

  pub(super) use test_time::TestTime;
}

const SPEC: &str = "specs/impl/pending_islands_timer_pruning_impl.qnt";
const DELAY: Duration = Duration::from_secs(1);

/// What the source stage does with the timers of its island while it is created.
#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(tag = "tag")]
enum Usage {
  NoHandle,
  DroppedHandle,
  TimersHandle,
  RegistryHandle,
  ScheduledTimer,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  registry_kept: bool,
  started: bool,
  delivered: usize,
}

/// The clock of the stream. Every `StageTimerRegistry` and `StageTimers` owns a reference to it, so
/// the number of owners tells whether the running island has a registry.
struct StreamClock(Arc<ManualClock>);

impl Clock for StreamClock {
  fn monotonic(&self) -> Duration {
    self.0.monotonic()
  }
}

struct Quiet;

impl OutHandler for Quiet {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl InHandler for Quiet {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    panic!("the source emits nothing")
  }
}

struct CountCalls(Arc<AtomicUsize>);

impl TimerHandler for CountCalls {
  fn on_timer(&mut self, _: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// The one handle through which the source stage can reach the registry after its creation.
#[derive(Clone)]
enum Handle {
  Timers(StageTimers),
  Registry(StageTimerRegistry),
}

/// What the source stage and the test share.
#[derive(Clone, Default)]
struct Probe {
  handle: Arc<Mutex<Option<Handle>>>,
  started: Arc<AtomicBool>,
  calls: Arc<AtomicUsize>,
}

impl Probe {
  fn source(&self, ins: Vec<usize>, outs: Vec<usize>) -> StageLogic {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_out_handler(0, Box::new(Quiet));
    let probe = self.clone();
    logic.set_pre_start(move |_| {
      probe.pre_start();
      Ok(())
    });
    logic
  }

  fn take_timers(&self, usage: Usage, registry: impl FnOnce() -> StageTimerRegistry) {
    let handle = match usage {
      | Usage::NoHandle => None,
      | Usage::DroppedHandle => {
        drop(registry().stage_timers(0));
        None
      },
      | Usage::TimersHandle => Some(Handle::Timers(registry().stage_timers(0))),
      | Usage::RegistryHandle => Some(Handle::Registry(registry())),
      | Usage::ScheduledTimer => {
        let registry = registry();
        registry.attach(0, Box::new(CountCalls(self.calls.clone())));
        registry.stage_timers(0).schedule_once(TimerKey::STAGE, DELAY).expect("the timer is scheduled");
        None
      },
    };
    *self.handle.lock().unwrap() = handle;
  }

  /// A stage that kept a handle uses it for the first time.
  fn pre_start(&self) {
    match &*self.handle.lock().unwrap() {
      | None => {},
      | Some(Handle::Timers(timers)) => timers.schedule_once(TimerKey::STAGE, DELAY).expect("the timer is scheduled"),
      | Some(Handle::Registry(registry)) => {
        registry.attach(0, Box::new(CountCalls(self.calls.clone())));
        registry.stage_timers(0).schedule_once(TimerKey::STAGE, DELAY).expect("the timer is scheduled");
      },
    }
    self.started.store(true, Ordering::SeqCst);
  }

  /// Whether the timer that a `StageTimers` scheduled still waits. Without a registry none does.
  fn waits(&self) -> bool {
    matches!(&*self.handle.lock().unwrap(), Some(Handle::Timers(timers)) if timers.is_active(TimerKey::STAGE))
  }
}

fn sink(ins: Vec<usize>, outs: Vec<usize>) -> StageLogic {
  let mut logic = StageLogic::new(ins, outs);
  logic.set_in_handler(0, Box::new(Quiet));
  logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  logic
}

/// How many owners of the clock an island adds before and after its actor starts.
#[derive(Debug, PartialEq)]
struct Owners {
  handed_over: usize,
  running: usize,
}

struct Harness {
  usage: Usage,
  system: ActorSystem,
  materializer: StreamMaterializer,
  time: Arc<ManualClock>,
  clock: Arc<StreamClock>,
  /// The owners of the clock that an island without a registry adds.
  bare: Owners,
  /// The owners of the clock before the traversal ran.
  idle_owners: usize,
  probe: Probe,
  registry_kept: bool,
  waited: bool,
}

impl Harness {
  fn new(usage: Usage) -> Self {
    let time = Arc::new(ManualClock::new(Duration::from_secs(1)));
    let wheel =
      Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(Duration::from_millis(10)), time.clone()));
    let setup = ActorSystemSetup::empty()
      .with_setup(SchedulerSetup::new(move |_, _, _| wheel.clone() as Arc<dyn Scheduler>))
      .with_setup(ClockSetup::new(time.clone()));
    let system = ActorSystem::with_setup("TimerPruning", Arc::new(ChannelBoundary::new()), setup);
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    let clock = Arc::new(StreamClock(time.clone()));
    let materializer =
      StreamMaterializer::defaults().with_supervisor(&supervisor).with_clock(SharedClock::new(clock.clone()));
    let mut harness = Self {
      usage,
      system,
      materializer,
      time,
      clock,
      bare: Owners { handed_over: 0, running: 0 },
      idle_owners: 0,
      probe: Probe::default(),
      registry_kept: false,
      waited: false,
    };
    harness.calibrate();
    harness
  }

  /// Learns what the owners of the clock tell, from islands that get a registry or none by hand.
  fn calibrate(&mut self) {
    // The first island waits for the stream supervisor, which starts on a thread of its own.
    self.host_by_hand(false);
    self.bare = self.host_by_hand(false);
    let one_more = Owners { handed_over: self.bare.handed_over + 1, running: self.bare.running + 1 };
    assert_eq!(self.host_by_hand(true), one_more, "the registry of an island is one more owner");
  }

  fn host_by_hand(&mut self, has_registry: bool) -> Owners {
    let before = Arc::strong_count(&self.clock);
    let timers = has_registry.then(|| StageTimerRegistry::new(SharedClock::new(self.clock.clone())));
    let probe = Probe::default();
    let stages = vec![probe.source(vec![], vec![0]), sink(vec![0], vec![])];
    let interpreter = GraphInterpreter::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    drop(self.materializer.materialize_interpreter(interpreter, timers).expect("host an island"));
    let handed_over = Arc::strong_count(&self.clock) - before;
    let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(5));
    while !probe.started.load(Ordering::SeqCst) {
      assert!(Instant::now() < deadline, "the island starts");
      self.system.run_until_idle();
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
    Owners { handed_over, running: Arc::strong_count(&self.clock) - before }
  }

  /// Runs a traversal whose source uses the timers of its island as `usage` says. The actor of the
  /// island is spawned, and starts when the test drives the system.
  fn materialize(&mut self) {
    self.idle_owners = Arc::strong_count(&self.clock);
    let mut builder = TraversalBuilder::linear();
    let (usage, probe) = (self.usage, self.probe.clone());
    builder.push_atomic(1, 0, 1, move |ins, outs, cx| {
      probe.take_timers(usage, || cx.env().timers().expect("the timers of the island").clone());
      Ok((probe.source(ins, outs), MatValue::not_used()))
    });
    builder.push_atomic(2, 1, 0, |ins, outs, _| Ok((sink(ins, outs), MatValue::not_used())));
    builder.add_keep_none();
    builder.complete().unwrap();
    let traversal = builder.build_traversal().unwrap();
    drop(self.materializer.materialize_traversal(&traversal).expect("materialize the traversal"));
    assert!(!self.probe.started.load(Ordering::SeqCst), "the island starts in the next step");
  }

  fn start(&mut self) {
    self.system.run_until_idle();
    self.waited = self.probe.waits();
  }

  fn elapse(&mut self) {
    self.time.advance(DELAY + Duration::from_millis(20));
    self.system.run_until_idle();
  }

  fn island_has_registry(&self) -> bool {
    let handles = usize::from(self.probe.handle.lock().unwrap().is_some());
    let started = self.probe.started.load(Ordering::SeqCst);
    let bare = if started { self.bare.running } else { self.bare.handed_over };
    let owners = Arc::strong_count(&self.clock) - self.idle_owners;
    assert!((bare + handles..=bare + handles + 1).contains(&owners), "{owners} owners of the clock, {bare} expected");
    owners > bare + handles
  }

  fn observe(&self) -> Observation {
    // Without a handler, a timer that its island delivered is one that waited and no longer does.
    let without_handler = usize::from(self.waited && !self.probe.waits());
    Observation {
      registry_kept: self.registry_kept,
      started: self.probe.started.load(Ordering::SeqCst),
      delivered: self.probe.calls.load(Ordering::SeqCst) + without_handler,
    }
  }
}

impl Drop for Harness {
  fn drop(&mut self) {
    self.materializer.shutdown();
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// The first step at which the implementation leaves the spec.
#[derive(Clone, Debug, PartialEq)]
struct Divergence {
  step: usize,
  action: String,
  spec: Observation,
  implementation: Observation,
}

#[derive(Default, Debug)]
struct Progress {
  steps: usize,
  action: String,
  divergence: Option<Divergence>,
}

#[derive(Debug, Deserialize)]
#[serde(transparent)]
struct Compared {
  state: Observation,
  #[serde(skip)]
  progress: Option<Rc<RefCell<Progress>>>,
}

impl PartialEq for Compared {
  fn eq(&self, actual: &Self) -> bool {
    if self.state == actual.state {
      return true;
    }
    let mut progress = actual.progress.as_ref().expect("implementation state").borrow_mut();
    let divergence = Divergence {
      step: progress.steps - 1,
      action: progress.action.clone(),
      spec: self.state,
      implementation: actual.state,
    };
    progress.divergence.get_or_insert(divergence);
    false
  }
}

struct PruningDriver {
  harness: Option<Harness>,
  progress: Rc<RefCell<Progress>>,
}

impl ReplayDriver for PruningDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let mut progress = self.progress.borrow_mut();
    progress.steps += 1;
    progress.action = step.action_taken().to_owned();
    if step.action_taken() == "Init" {
      let usage = Usage::deserialize(step.nondet_pick("usage").expect("how the stage uses its timers").clone())?;
      self.harness = Some(Harness::new(usage));
      return Ok(());
    }
    let harness = self.harness.as_mut().expect("an initialized harness");
    match step.action_taken() {
      | "Materialize" => {
        harness.materialize();
        harness.registry_kept = harness.island_has_registry();
      },
      | "Start" => harness.start(),
      | "Elapse" => harness.elapse(),
      | action => panic!("unknown action {action}"),
    }
    if step.action_taken() != "Materialize" {
      assert_eq!(harness.island_has_registry(), harness.registry_kept, "a running island keeps what it was given");
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Compared> {
    let state = self.harness.as_ref().expect("an initialized harness").observe();
    Ok(Compared { state, progress: Some(self.progress.clone()) })
  }
}

impl State<PruningDriver> for Compared {
  fn from_driver(driver: &PruningDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for PruningDriver {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays `run` and returns its number of states, or where the implementation leaves it.
fn replay(run: &str) -> Result<usize, Divergence> {
  let config = TestRunner {
    test_name: run.into(),
    gen_config: TestConfig {
      spec: SPEC.into(),
      main: None,
      test: run.into(),
      max_samples: Some(1),
      seed: "0x3323".into(),
    },
  };
  let progress = Rc::new(RefCell::new(Progress::default()));
  let driver = PruningDriver { harness: None, progress: progress.clone() };
  let result = match ReplayMode::from_env().unwrap() {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  };
  let mut report = progress.borrow_mut();
  match (result, report.divergence.take()) {
    | (Ok(()), None) => Ok(report.steps),
    | (Err(_), Some(divergence)) => Err(divergence),
    | (status, divergence) => panic!("{run}: replay status {status:?}, divergence {divergence:?}"),
  }
}

#[test]
#[ignore = "MBT replay: requires Quint or the trace cache"]
fn pending_islands_timer_pruning_replays_all_runs() {
  for run in [
    "noHandlePrunesTest",
    "droppedHandlePrunesTest",
    "timersHandleSurvivesUntilPreStartTest",
    "registryHandleSurvivesUntilPreStartTest",
    "scheduledTimerIsKeptTest",
  ] {
    assert_eq!(replay(run), Ok(4), "{run}");
  }
}

/// Each mutant hands over the wrong answer for the registry, and the implementation leaves it at that
/// step, in `registryKept` alone.
#[test]
#[ignore = "MBT negative controls: requires Quint or the trace cache"]
fn pending_islands_timer_pruning_rejects_mutants() {
  for (run, mutant_keeps, implementation_keeps) in [
    ("mutantKeepUnusedTest", true, false),
    ("mutantDropTimersHandleTest", false, true),
    ("mutantDropRegistryHandleTest", false, true),
    ("mutantDropScheduledTimerTest", false, true),
  ] {
    let handed_over = |registry_kept| Observation { registry_kept, started: false, delivered: 0 };
    let divergence = Divergence {
      step: 1,
      action: "Materialize".to_owned(),
      spec: handed_over(mutant_keeps),
      implementation: handed_over(implementation_keeps),
    };
    assert_eq!(replay(run), Err(divergence), "{run}");
  }
}
