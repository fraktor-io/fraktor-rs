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

//! Replays the walks of `named_execution_context_contract.qnt` on a real `ActorSystem` with
//! real threads: which dispatcher an id leads to, and how long the executor of a looked-up
//! pinned dispatcher lives (#1750, #3051).
//!
//! The factory of the pinned dispatcher keeps each task until the walk starts it, and the
//! scheduler keeps the shutdown action until the walk takes it out. No outcome depends on
//! how fast a thread is.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  fmt, io, mem,
  num::NonZeroUsize,
  rc::Rc,
  result,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{channel, Receiver, Sender},
    Arc, Condvar, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    dispatch_settings::DispatchSettings,
    scheduler::{Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
    setup::{ActorSystemSetup, SchedulerSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput,
    DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
  },
  message::Message,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/named_execution_context_contract.qnt";
const MAIN: &str = "named_execution_context_contract";
const SEED: &str = "0x1750";
const SAMPLES: usize = 60;
const STEPS: usize = 25;
const POOLED: &str = "pooled-dispatcher";
const ALIAS_TO_POOLED: &str = "alias-to-pooled";
const CALLING: &str = "calling-thread-dispatcher";
const CALLING_WITH_SLOT: &str = "calling-with-slot";
/// The pinned dispatcher of the lookups alone, whose executors nobody counts.
const PINNED: &str = "looked-up-pinned-dispatcher";
/// The pinned dispatcher that the walk keeps a handle of.
const HELD_PINNED: &str = "held-pinned-dispatcher";
/// Tells the shutdown action of the held dispatcher from the other tasks of the scheduler.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1750);
/// How long a thread gets to do its work. No outcome is decided by it.
const HUNG: Duration = Duration::from_secs(30);

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(HUNG)
}

type Waiting = (Arc<dyn DispatcherExecutor>, Runnable);
type Timer = (Arc<dyn SchedulerTask>, Arc<dyn TaskExecutor>);

#[derive(Default)]
struct Work {
  /// The tasks that the executor has taken and the walk has not started.
  waiting: Vec<Waiting>,
  running: usize,
  made: usize,
  shutdowns: usize,
  /// The shutdown actions that wait in the scheduler.
  timers: Vec<Timer>,
}

#[derive(Default)]
struct Shared {
  work: Mutex<Work>,
  changed: Condvar,
}

impl Shared {
  fn change<T>(&self, change: impl FnOnce(&mut Work) -> T) -> T {
    let changed = change(&mut self.work.lock().unwrap());
    self.changed.notify_all();
    changed
  }

  fn wait_for_the_end_of_the_task(&self) -> Result {
    let work = self.work.lock().unwrap();
    if self.changed.wait_timeout_while(work, limit(), |work| work.running > 0).unwrap().1.timed_out() {
      return Err(io::Error::other("the task did not end").into());
    }
    Ok(())
  }
}

/// Counts a task that runs until it has ended, with what its dispatcher does then.
struct Running(Arc<Shared>);

impl Drop for Running {
  fn drop(&mut self) {
    self.0.change(|work| work.running -= 1);
  }
}

/// The one thread of the held dispatcher, which gets a task when the walk starts it.
struct GatedExecutor {
  pool: Arc<dyn DispatcherExecutor>,
  is_shut: AtomicBool,
  shared: Arc<Shared>,
}

impl DispatcherExecutor for GatedExecutor {
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    self.shared.change(|work| work.waiting.push((Arc::clone(&self.pool), task)));
    Ok(())
  }

  fn shutdown(&self) {
    if !self.is_shut.swap(true, Ordering::AcqRel) {
      self.shared.change(|work| work.shutdowns += 1);
    }
    self.pool.shutdown();
  }
}

struct GatedFactory {
  pools: ThreadPoolExecutorFactory,
  shared: Arc<Shared>,
}

impl DispatcherExecutorFactory for GatedFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    panic!("a pinned dispatcher asks for a pinned executor")
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.shared.change(|work| work.made += 1);
    let pool = Arc::from(self.pools.create_pinned(name));
    Box::new(GatedExecutor { pool, is_shut: AtomicBool::new(false), shared: Arc::clone(&self.shared) })
  }
}

struct NeverCancelled;

impl Cancellable for NeverCancelled {
  fn cancel(&self) -> bool {
    false
  }

  fn is_cancelled(&self) -> bool {
    false
  }
}

/// Keeps the shutdown actions of the held dispatcher. It drops those of the others, which
/// shuts them down at once.
struct HeldScheduler(Arc<Shared>);

impl Scheduler for HeldScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    if delay == SHUTDOWN_TIMEOUT {
      self.0.change(|work| work.timers.push((task, executor)));
    } else if delay.is_zero() {
      executor.execute(Box::new(move || task.run())).expect("the executor takes the task");
    }
    Ok(Arc::new(NeverCancelled))
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
#[expect(clippy::enum_variant_names, reason = "the replay reads the names of the model")]
enum DispatcherId {
  NoId,
  DefaultId,
  PooledId,
  AliasToPooledId,
  CallingId,
  CallingWithSlotId,
  DefaultCallingId,
  InternalId,
  BlockingIoId,
  PinnedId,
  UnknownId,
}

/// Where the task of the last lookup ran, by the name of its thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Target {
  NotLookedUp,
  CallingThread,
  DefaultContext,
  PoolSlot,
  BuiltinSlot,
  PinnedDedicated,
  NoExecutor,
  NotConfigured,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
#[expect(clippy::enum_variant_names, reason = "the replay reads the names of the model")]
enum Task {
  NoTask,
  Queued,
  Running,
}

fn start_system(dispatchers: Dispatchers, shared: &Arc<Shared>) -> ActorSystem {
  let scheduler = Arc::new(HeldScheduler(Arc::clone(shared)));
  let mut aliases = DispatchSettings::new();
  aliases.alias_dispatcher(ALIAS_TO_POOLED, POOLED);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(SchedulerSetup::new(move |_, _, _| Arc::clone(&scheduler) as Arc<dyn Scheduler>))
    .with_setup(dispatchers)
    .with_setup(aliases);
  ActorSystem::with_setup("NamedContext", Arc::new(ChannelBoundary::new()), setup)
}

fn calling_thread(id: &str) -> DispatcherConfig {
  DispatcherConfig { id: id.to_owned(), kind: DispatcherKind::CallingThread }
}

/// Gives the dispatcher `id` of `system` a task and tells where it ran.
fn target_of(system: &ActorSystem, id: &str) -> Result<Target> {
  let context = match system.dispatcher_execution_context(id) {
    | Ok(context) => context,
    | Err(error) if error.to_string().contains("not configured") => return Ok(Target::NotConfigured),
    | Err(error) if error.to_string().contains("has no executor") => return Ok(Target::NoExecutor),
    | Err(error) => return Err(io::Error::other(error.to_string()).into()),
  };
  let (place, places) = channel();
  context
    .execute(Box::new(move || {
      let current = thread::current();
      place.send((current.id(), current.name().unwrap_or_default().to_owned())).expect("the walk waits");
    }))
    .expect("the executor takes the task");
  let (thread, name) = places.recv_timeout(limit())?;
  if thread == thread::current().id() {
    return Ok(Target::CallingThread);
  }
  let threads = [
    (POOLED, Target::PoolSlot),
    (PINNED, Target::PinnedDedicated),
    (INTERNAL_DISPATCHER_ID, Target::BuiltinSlot),
    (DEFAULT_BLOCKING_IO_DISPATCHER_ID, Target::BuiltinSlot),
    (DEFAULT_DISPATCHER_ID, Target::DefaultContext),
  ];
  let target = threads.iter().find(|(id, _)| name.starts_with(&format!("NamedContext-{id}")));
  Ok(target.ok_or_else(|| io::Error::other(format!("no dispatcher has the thread `{name}`")))?.1)
}

/// The task that the walk has handed over, as its own ends of the channels.
struct Handed {
  started: Receiver<()>,
  /// Lets the task end.
  end: Sender<()>,
}

/// One walk: a system with every type of dispatcher.
struct World {
  system: ActorSystem,
  shared: Arc<Shared>,
  held: Option<Arc<dyn TaskExecutor>>,
  handed: Option<Handed>,
  lookup: DispatcherId,
  target: Target,
}

impl World {
  fn new() -> Self {
    let shared = Arc::new(Shared::default());
    let pools = || ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).expect("one thread"));
    let gated = GatedFactory { pools: pools(), shared: Arc::clone(&shared) };
    let dispatchers = Dispatchers::new(vec![calling_thread(CALLING), calling_thread(CALLING_WITH_SLOT)])
      .with_executor(POOLED, Arc::new(pools()), Throughput::new(5))
      .with_executor(CALLING_WITH_SLOT, Arc::new(pools()), Throughput::new(5))
      .with_pinned(PINNED, Arc::new(pools()))
      .with_pinned(HELD_PINNED, Arc::new(gated))
      .with_shutdown_timeout(HELD_PINNED, SHUTDOWN_TIMEOUT);
    let system = start_system(dispatchers, &shared);
    Self { system, shared, held: None, handed: None, lookup: DispatcherId::NoId, target: Target::NotLookedUp }
  }

  fn look_up(&mut self, lookup: DispatcherId, id: &str) -> Result {
    self.lookup = lookup;
    self.target = target_of(&self.system, id)?;
    Ok(())
  }

  /// Looks the default dispatcher up in a system whose default is the calling thread.
  fn look_up_the_calling_default(&mut self) -> Result {
    self.lookup = DispatcherId::DefaultCallingId;
    let mut system = start_system(Dispatchers::new(vec![calling_thread(DEFAULT_DISPATCHER_ID)]), &self.shared);
    self.target = target_of(&system, DEFAULT_DISPATCHER_ID)?;
    system.close().map_err(|error| io::Error::other(format!("{error:?}")))?;
    Ok(())
  }

  fn submit(&mut self) -> Result {
    let dispatcher = self.held.as_ref().ok_or_else(|| io::Error::other("nobody has the dispatcher"))?;
    let ((start, started), (end, ended)) = (channel(), channel::<()>());
    dispatcher
      .execute(Box::new(move || {
        start.send(()).expect("the walk waits");
        // An error says that the walk is over, which lets the task end, too.
        match ended.recv() {
          | Ok(()) | Err(_) => {},
        }
      }))
      .expect("the executor takes the task");
    self.handed = Some(Handed { started, end });
    Ok(())
  }

  fn start(&self) -> Result {
    let (pool, task) =
      self.shared.change(|work| work.waiting.pop()).ok_or_else(|| io::Error::other("no task waits"))?;
    self.shared.change(|work| work.running += 1);
    let running = Running(Arc::clone(&self.shared));
    let taken = pool.execute(Runnable::new(move || {
      task.run();
      drop(running);
    }));
    taken.map_err(|_| io::Error::other("the pool refused the task"))?;
    self.handed.as_ref().ok_or_else(|| io::Error::other("no task was handed over"))?.started.recv_timeout(limit())?;
    Ok(())
  }

  fn finish(&mut self) -> Result {
    drop(self.handed.take().map(|handed| handed.end));
    self.shared.wait_for_the_end_of_the_task()
  }

  fn timeout(&self) -> Result {
    let timer = self.shared.change(|work| (!work.timers.is_empty()).then(|| work.timers.remove(0)));
    let (task, executor) = timer.ok_or_else(|| io::Error::other("no shutdown waits"))?;
    executor.execute(Box::new(move || task.run())).expect("the executor takes the task");
    Ok(())
  }

  /// Does on the system what the model does, or should have done, at `action`.
  fn apply(&mut self, action: &str) -> Result {
    match action {
      | "spawnOnBuiltin" => {
        self.system.actor_of(Props::new(|| Idle).with_dispatcher(INTERNAL_DISPATCHER_ID));
        Ok(())
      },
      | "lookupDefault" => self.look_up(DispatcherId::DefaultId, DEFAULT_DISPATCHER_ID),
      | "lookupPooled" => self.look_up(DispatcherId::PooledId, POOLED),
      | "lookupAliasToPooled" => self.look_up(DispatcherId::AliasToPooledId, ALIAS_TO_POOLED),
      | "lookupCalling" => self.look_up(DispatcherId::CallingId, CALLING),
      | "lookupCallingWithSlot" | "mutantSlotBeforeCallingThread" => {
        self.look_up(DispatcherId::CallingWithSlotId, CALLING_WITH_SLOT)
      },
      | "lookupDefaultCalling" => self.look_up_the_calling_default(),
      | "lookupInternal" | "mutantSkipBuiltinFactory" => self.look_up(DispatcherId::InternalId, INTERNAL_DISPATCHER_ID),
      | "lookupBlockingIo" => self.look_up(DispatcherId::BlockingIoId, DEFAULT_BLOCKING_IO_DISPATCHER_ID),
      | "lookupPinned" | "mutantRejectPinned" => self.look_up(DispatcherId::PinnedId, PINNED),
      | "lookupUnknown" => self.look_up(DispatcherId::UnknownId, "no-such-dispatcher"),
      | "openPinned" => {
        let found = self.system.dispatcher_execution_context(HELD_PINNED);
        self.held = Some(found.map_err(|error| io::Error::other(error.to_string()))?);
        Ok(())
      },
      | "submitTask" => self.submit(),
      | "startTask" => self.start(),
      | "finishTask" => self.finish(),
      | "dropPinned" | "mutantDropShutsDown" => {
        self.held = None;
        Ok(())
      },
      | "timeout" | "mutantTimeoutForgetsTheTask" | "mutantTimeoutKeepsTheThread" => self.timeout(),
      | other => Err(io::Error::other(format!("unknown action `{other}`")).into()),
    }
  }

  fn observed(&self) -> Observed {
    let work = self.shared.work.lock().unwrap();
    let task = match (work.waiting.len(), work.running) {
      | (0, 0) => Task::NoTask,
      | (1, 0) => Task::Queued,
      | (0, 1) => Task::Running,
      | other => panic!("the walk has one task at a time, not {other:?}"),
    };
    Observed {
      lookup: self.lookup,
      target: self.target,
      is_held: self.held.is_some(),
      task,
      timers: work.timers.len(),
      made: work.made,
      shutdowns: work.shutdowns,
    }
  }
}

impl Drop for World {
  /// Lets the task go before the system waits for its actors.
  fn drop(&mut self) {
    drop(self.handed.take());
    drop(self.shared.change(|work| mem::take(&mut work.waiting)));
    self.system.close().expect("the system closes");
  }
}

/// What the model and the system are compared by.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  lookup: DispatcherId,
  target: Target,
  is_held: bool,
  task: Task,
  timers: usize,
  made: usize,
  shutdowns: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Schedule {
  Unscheduled,
  Scheduled,
  Rescheduled,
}

/// The state of the model.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Contract {
  has_builtin_actor: bool,
  lookup: DispatcherId,
  target: Target,
  is_held: bool,
  task: Task,
  schedule: Schedule,
  made: usize,
  shutdowns: usize,
}

impl Contract {
  fn observed(&self) -> Observed {
    Observed {
      lookup: self.lookup,
      target: self.target,
      is_held: self.is_held,
      task: self.task,
      timers: usize::from(self.schedule != Schedule::Unscheduled),
      made: self.made,
      shutdowns: self.shutdowns,
    }
  }
}

/// The first state of a walk in which the model and the system differ.
#[derive(Debug)]
struct Divergence {
  action: String,
  model: Observed,
  real: Observed,
}

#[derive(Default)]
struct Walks {
  current: Option<World>,
  action: String,
  started: usize,
  compared: BTreeSet<String>,
  /// The built-in dispatcher was looked up before and after an actor used it.
  builtin_lookups: BTreeSet<bool>,
  /// The most executors that one walk has made.
  most_made: usize,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, action: &str) -> Result {
    action.clone_into(&mut self.action);
    if action == "init" {
      self.started += 1;
      self.current = Some(World::new());
      return Ok(());
    }
    self.current.as_mut().map_or(Ok(()), |world| world.apply(action))
  }

  fn compare(&mut self, contract: &Contract) {
    let Some(world) = &self.current else { return };
    let (model, real) = (contract.observed(), world.observed());
    self.compared.insert(self.action.clone());
    self.most_made = self.most_made.max(real.made);
    if self.action == "lookupInternal" {
      self.builtin_lookups.insert(contract.has_builtin_actor);
    }
    if real != model {
      self.current = None;
      self.divergences.push(Divergence { action: mem::take(&mut self.action), model, real });
    }
  }
}

/// The state of the model, or the walks that compare themselves with it.
enum Compared {
  Model(Contract),
  Walks(Rc<RefCell<Walks>>),
}

impl fmt::Debug for Compared {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Model(model) => model.fmt(f),
      | Self::Walks(walks) => walks.borrow().divergences.fmt(f),
    }
  }
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Vars {
      state: Contract,
    }
    Vars::deserialize(deserializer).map(|vars| Self::Model(vars.state))
  }
}

impl PartialEq for Compared {
  /// Notes a divergence and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Walks(walks)) | (Self::Walks(walks), Self::Model(model)) => {
        walks.borrow_mut().compare(model);
        true
      },
      | _ => false,
    }
  }
}

struct ContextDriver(Rc<RefCell<Walks>>);

impl State<ContextDriver> for Compared {
  fn from_driver(driver: &ContextDriver) -> Result<Self> {
    Ok(Self::Walks(Rc::clone(&driver.0)))
  }
}

impl ReplayDriver for ContextDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.0.borrow_mut().apply(step.action_taken())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ContextDriver {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay(step: &str) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let driver = ContextDriver(Rc::clone(&walks));
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let walks = walks.take();
  assert_eq!(walks.started, SAMPLES, "{step}: every walk is replayed");
  walks
}

/// Replays the walks of a broken model. The system leaves them at `mutant` alone, and differs
/// from the model in nothing but what `repair` puts right.
fn leaves_at(step: &str, mutant: &str, repair: impl Fn(&mut Observed)) {
  let divergences = replay(step).divergences;
  assert!(!divergences.is_empty(), "the system must leave {step}");
  for Divergence { action, mut model, real } in divergences {
    assert_eq!(action, mutant, "{step}: the model has {model:?}, the system {real:?}");
    repair(&mut model);
    assert_eq!(model, real, "{step}: nothing else differs at {mutant}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via mbt-replays/named-execution-context.json"]
fn a_dispatcher_looked_up_by_its_id_runs_tasks_as_in_the_model() {
  let walks = replay("step");
  assert!(walks.divergences.is_empty(), "the system left the model: {:#?}", walks.divergences.first());
  let expected = [
    "dropPinned",
    "finishTask",
    "init",
    "lookupAliasToPooled",
    "lookupBlockingIo",
    "lookupCalling",
    "lookupCallingWithSlot",
    "lookupDefault",
    "lookupDefaultCalling",
    "lookupInternal",
    "lookupPinned",
    "lookupPooled",
    "lookupUnknown",
    "openPinned",
    "spawnOnBuiltin",
    "startTask",
    "submitTask",
    "timeout",
  ];
  assert_eq!(walks.compared.into_iter().collect::<Vec<_>>(), expected);
  assert_eq!(walks.builtin_lookups, BTreeSet::from([false, true]));
  assert_eq!(walks.most_made, 3, "a walk makes the executor again twice");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via mbt-replays/named-execution-context-mutants.json"]
fn the_dispatchers_leave_every_broken_model() {
  leaves_at("mutantStepSkipBuiltinFactory", "mutantSkipBuiltinFactory", |model| {
    assert_eq!(mem::replace(&mut model.target, Target::BuiltinSlot), Target::NoExecutor);
  });
  leaves_at("mutantStepSlotBeforeCallingThread", "mutantSlotBeforeCallingThread", |model| {
    assert_eq!(mem::replace(&mut model.target, Target::CallingThread), Target::PoolSlot);
  });
  leaves_at("mutantStepRejectPinned", "mutantRejectPinned", |model| {
    assert_eq!(mem::replace(&mut model.target, Target::PinnedDedicated), Target::NoExecutor);
  });
  // The last handle leaves the executor to the shutdown action, also while a task has it.
  leaves_at("mutantStepDropShutsDown", "mutantDropShutsDown", |model| model.shutdowns -= 1);
  leaves_at("mutantStepTimeoutForgetsTheTask", "mutantTimeoutForgetsTheTask", |model| model.shutdowns -= 1);
  leaves_at("mutantStepTimeoutKeepsTheThread", "mutantTimeoutKeepsTheThread", |model| model.shutdowns += 1);
}
