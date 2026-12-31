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

//! 1:1 `quint-connect` replay of `specs/boundary/pinned_dispatcher_life_boundary.qnt` on a
//! real system (#3051): an actor on a pinned dispatcher, the dispatcher that its
//! `ActorContext` hands out, and the threads of `ThreadPoolExecutorFactory`.
//!
//! Only the scheduler is the test's own. It keeps the shutdown action of the pinned dispatcher
//! until the walk takes it out, so no outcome depends on how fast a thread is.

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
  thread::{self, ThreadId},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{
  condvar::CondvarSignalFactory,
  thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory},
};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    scheduler::{Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
    setup::{ActorSystemSetup, SchedulerSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_port::{
  executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/boundary/pinned_dispatcher_life_boundary.qnt";
const MAIN: &str = "pinned_dispatcher_life_boundary";
const SEED: &str = "0x3051";
const SAMPLES: usize = 60;
const STEPS: usize = 20;
const PINNED: &str = "pinned-dispatcher";
const OWN_THREADS: &str = "PinnedLife-pinned-dispatcher-";
/// Tells the shutdown action of the pinned dispatcher from the other tasks of the scheduler.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3051);
/// How long a thread gets to do its work. No outcome is decided by it.
const HUNG: Duration = Duration::from_secs(30);

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(HUNG)
}

#[derive(Default)]
struct Work {
  /// The tasks that an executor has taken and that have not ended.
  tasks: usize,
  made: usize,
  shutdowns: usize,
  /// The shutdown actions that wait in the scheduler.
  timers: Vec<(Arc<dyn SchedulerTask>, Arc<dyn TaskExecutor>)>,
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

  fn wait_until(&self, what: &str, mut is_done: impl FnMut(&Work) -> bool) -> Result {
    let work = self.work.lock().unwrap();
    if self.changed.wait_timeout_while(work, limit(), |work| !is_done(work)).unwrap().1.timed_out() {
      return Err(io::Error::other(format!("{what} did not happen")).into());
    }
    Ok(())
  }
}

/// Counts a task until it has ended, with what its dispatcher does then.
struct TaskCount(Arc<Shared>);

impl Drop for TaskCount {
  fn drop(&mut self) {
    self.0.change(|work| work.tasks -= 1);
  }
}

/// The thread pool of a pinned dispatcher, with a note of its tasks and its shutdown.
struct NotedExecutor {
  pool: Box<dyn DispatcherExecutor>,
  is_shut: AtomicBool,
  shared: Arc<Shared>,
}

impl DispatcherExecutor for NotedExecutor {
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    self.shared.change(|work| work.tasks += 1);
    let count = TaskCount(Arc::clone(&self.shared));
    self.pool.execute(Runnable::new(move || {
      task.run();
      drop(count);
    }))
  }

  fn shutdown(&self) {
    if !self.is_shut.swap(true, Ordering::AcqRel) {
      self.shared.change(|work| work.shutdowns += 1);
    }
    self.pool.shutdown();
  }
}

struct NotedFactory {
  pools: ThreadPoolExecutorFactory,
  shared: Arc<Shared>,
}

impl NotedFactory {
  fn noted(&self, pool: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    self.shared.change(|work| work.made += 1);
    Box::new(NotedExecutor { pool, is_shut: AtomicBool::new(false), shared: Arc::clone(&self.shared) })
  }
}

impl DispatcherExecutorFactory for NotedFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.noted(self.pools.create(name))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.noted(self.pools.create_pinned(name))
  }

  fn create_pinned_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.noted(self.pools.create_pinned_with_settings(name, settings))
  }

  fn makes_thread_pool(&self, settings: &ExecutorSettings) -> bool {
    self.pools.makes_thread_pool(settings)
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

/// Keeps the shutdown actions of the pinned dispatcher. Nothing else in the system waits for time.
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

type Place = (ThreadId, String);

fn place() -> Place {
  let current = thread::current();
  (current.id(), current.name().unwrap_or_default().to_owned())
}

/// Hands its dispatcher out, and tells where it starts and where it handles each message.
struct Pinned {
  dispatcher: Sender<Arc<dyn TaskExecutor>>,
  places: Sender<Place>,
}

impl Actor for Pinned {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.dispatcher.send(context.dispatcher()).expect("the walk waits");
    self.places.send(place()).expect("the walk waits");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    self.places.send(place()).expect("the walk waits");
    Ok(())
  }
}

/// Where the last work ran. `n` counts the threads of the dispatcher in the order in which
/// the walk has seen them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Ran {
  #[default]
  NoWork,
  OwnThread(i64),
  OtherThread,
  /// The dispatcher has thrown the work back, which the model never does.
  Refused,
}

/// One walk: a system with one pinned actor.
struct World {
  system: ActorSystem,
  shared: Arc<Shared>,
  actor: Option<ActorRef>,
  dispatcher: Option<Arc<dyn TaskExecutor>>,
  places: (Sender<Place>, Receiver<Place>),
  own_threads: Vec<ThreadId>,
  /// Lets the task that is held end.
  held: Option<Sender<()>>,
  ran: Ran,
}

impl World {
  fn new() -> Self {
    let shared = Arc::new(Shared::default());
    let one = NonZeroUsize::new(1).expect("one thread");
    let factory = NotedFactory { pools: ThreadPoolExecutorFactory::new(one), shared: Arc::clone(&shared) };
    // An idle thread stays, so that each executor has one thread for its whole life.
    let settings = ExecutorSettings { allow_core_timeout: Some(false), ..ExecutorSettings::empty() };
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ForkJoinExecutorFactory::new(one)), Throughput::new(5))
      .with_pinned(PINNED, Arc::new(factory))
      .with_executor_settings(PINNED, settings)
      .with_shutdown_timeout(PINNED, SHUTDOWN_TIMEOUT);
    let scheduler = Arc::new(HeldScheduler(Arc::clone(&shared)));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(SchedulerSetup::new(move |_, _, _| Arc::clone(&scheduler) as Arc<dyn Scheduler>))
      .with_setup(dispatchers);
    let system = ActorSystem::with_setup("PinnedLife", Arc::new(ChannelBoundary::new()), setup);
    let (places, own_threads) = (channel(), Vec::new());
    Self { system, shared, actor: None, dispatcher: None, places, own_threads, held: None, ran: Ran::NoWork }
  }

  /// Takes the place of the work that was just handed over.
  fn note_place(&mut self) -> Result {
    let (id, name) = self.places.1.recv_timeout(limit())?;
    self.ran = if name.starts_with(OWN_THREADS) {
      let known = self.own_threads.iter().position(|own| *own == id).unwrap_or_else(|| {
        self.own_threads.push(id);
        self.own_threads.len() - 1
      });
      Ran::OwnThread(i64::try_from(known)? + 1)
    } else {
      Ran::OtherThread
    };
    Ok(())
  }

  /// Waits until no more than `tasks` tasks run, with what follows their end.
  fn comes_down_to(&self, tasks: usize) -> Result {
    self.shared.wait_until("the end of a task", |work| work.tasks == tasks)
  }

  fn start(&mut self) -> Result {
    let (dispatcher, given) = channel();
    let senders = Mutex::new((dispatcher, self.places.0.clone()));
    let props = Props::new(move || {
      let (dispatcher, places) = senders.lock().unwrap().clone();
      Pinned { dispatcher, places }
    });
    self.actor = Some(self.system.actor_of(props.with_dispatcher(PINNED)));
    self.dispatcher = Some(given.recv_timeout(limit())?);
    self.note_place()?;
    self.comes_down_to(0)
  }

  fn message(&mut self) -> Result {
    let nobody = self.system.dead_letters();
    self.actor.as_ref().ok_or_else(|| io::Error::other("the actor has not started"))?.tell("where", nobody);
    self.note_place()?;
    self.comes_down_to(0)
  }

  fn stop(&mut self) -> Result {
    let actor = self.actor.take().ok_or_else(|| io::Error::other("no actor runs"))?;
    self.system.stop(&actor);
    self.shared.wait_until("the shutdown of the actor's dispatcher", |work| !work.timers.is_empty())?;
    self.comes_down_to(0)
  }

  /// Hands a task to the dispatcher, which stays in it until `held` is dropped.
  fn hold(&mut self) -> Result {
    let dispatcher = self.dispatcher.as_ref().ok_or_else(|| io::Error::other("nobody has the dispatcher"))?;
    let (end, ended) = channel::<()>();
    let places = self.places.0.clone();
    let task = Box::new(move || {
      places.send(place()).expect("the walk waits");
      // An error says that the walk is over, which lets the task end, too.
      match ended.recv() {
        | Ok(()) | Err(_) => {},
      }
    });
    if dispatcher.execute(task).is_err() {
      self.ran = Ran::Refused;
      return Ok(());
    }
    self.held = Some(end);
    self.note_place()
  }

  fn release(&mut self) -> Result {
    drop(self.held.take());
    self.comes_down_to(0)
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
      | "start" => self.start(),
      | "message" => self.message(),
      | "stop" | "mutantStopShutsDown" => self.stop(),
      | "task" | "mutantTaskElsewhere" => {
        self.hold()?;
        self.release()
      },
      | "hold" => self.hold(),
      | "release" => self.release(),
      | "timeout" | "mutantTimeoutForgetsTheTask" => self.timeout(),
      | "rest" => Ok(()),
      | other => Err(io::Error::other(format!("unknown action `{other}`")).into()),
    }
  }

  fn observed(&self) -> Observed {
    let work = self.shared.work.lock().unwrap();
    Observed { ran: self.ran, shutdowns: work.shutdowns, made: work.made, timers: work.timers.len() }
  }
}

impl Drop for World {
  /// Lets the held task go before the system waits for its actors.
  fn drop(&mut self) {
    drop(self.held.take());
    self.system.close().expect("the system closes");
  }
}

/// What the model and the system are compared by.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  ran: Ran,
  shutdowns: usize,
  made: usize,
  timers: usize,
}

/// The state of the model.
#[derive(Clone, Debug, Deserialize)]
struct Seen {
  ran: Ran,
  shutdowns: usize,
  made: usize,
  schedule: Schedule,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Schedule {
  Unscheduled,
  Scheduled,
  Rescheduled,
}

impl Seen {
  fn observed(&self) -> Observed {
    let timers = usize::from(self.schedule != Schedule::Unscheduled);
    Observed { ran: self.ran, shutdowns: self.shutdowns, made: self.made, timers }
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

  fn compare(&mut self, model: &Seen) {
    let Some(world) = &self.current else { return };
    let (model, real) = (model.observed(), world.observed());
    self.compared.insert(self.action.clone());
    self.most_made = self.most_made.max(real.made);
    if real != model {
      self.current = None;
      self.divergences.push(Divergence { action: mem::take(&mut self.action), model, real });
    }
  }
}

/// The state of the model, or the walks that compare themselves with it.
enum Compared {
  Model(Seen),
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
    #[derive(Deserialize)]
    struct Contract {
      seen: Seen,
    }
    Vars::deserialize(deserializer).map(|vars| Self::Model(vars.state.seen))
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

struct LifeDriver(Rc<RefCell<Walks>>);

impl State<LifeDriver> for Compared {
  fn from_driver(driver: &LifeDriver) -> Result<Self> {
    Ok(Self::Walks(Rc::clone(&driver.0)))
  }
}

impl ReplayDriver for LifeDriver {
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

impl Driver for LifeDriver {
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
  let driver = LifeDriver(Rc::clone(&walks));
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

/// Replays the walks of a broken dispatcher and gives where the real one left them, all at
/// `mutant`.
fn replay_mutant(step: &str, mutant: &str) -> Vec<Divergence> {
  let divergences = replay(step).divergences;
  assert!(!divergences.is_empty(), "the dispatcher must leave {step}");
  for divergence in &divergences {
    assert_eq!(divergence.action, mutant, "{step}: {divergence:#?}");
  }
  divergences
}

#[test]
#[ignore = "requires quint CLI on PATH; run via mbt-replays/pinned-dispatcher-life.json"]
fn a_pinned_dispatcher_lives_as_in_the_model() {
  let walks = replay("step");
  assert!(walks.divergences.is_empty(), "the dispatcher left the model: {:#?}", walks.divergences.first());
  let expected = ["hold", "init", "message", "release", "rest", "start", "stop", "task", "timeout"];
  assert_eq!(walks.compared.into_iter().collect::<Vec<_>>(), expected);
  assert_eq!(walks.most_made, 3, "a walk makes the executor again twice");
}

/// The system sends a late task to the thread of the dispatcher, not to another one.
#[test]
#[ignore = "requires quint CLI on PATH; run via mbt-replays/pinned-dispatcher-life-mutants.json"]
fn a_late_task_leaves_the_model_that_sends_it_elsewhere() {
  for Divergence { model, real, .. } in replay_mutant("mutantStepTaskElsewhere", "mutantTaskElsewhere") {
    assert_eq!(model.ran, Ran::OtherThread);
    assert!(matches!(real.ran, Ran::OwnThread(_)), "the late task ran on {:?}", real.ran);
  }
}

/// The end of the actor leaves the executor to the shutdown action.
#[test]
#[ignore = "requires quint CLI on PATH; run via mbt-replays/pinned-dispatcher-life-stop-mutant.json"]
fn a_stop_leaves_the_model_that_shuts_the_executor_down_at_once() {
  for Divergence { model, real, .. } in replay_mutant("mutantStepStopShutsDown", "mutantStopShutsDown") {
    assert_eq!((model.shutdowns, real.shutdowns), (1, 0));
    assert_eq!(Observed { shutdowns: 0, ..model }, real, "nothing but the shutdown differs");
  }
}

/// The shutdown action leaves the executor to a task in flight.
#[test]
#[ignore = "requires quint CLI on PATH; run via mbt-replays/pinned-dispatcher-life-timeout-mutant.json"]
fn a_timeout_leaves_the_model_that_forgets_the_task_in_flight() {
  for Divergence { model, real, .. } in replay_mutant("mutantStepTimeoutForgetsTheTask", "mutantTimeoutForgetsTheTask")
  {
    assert_eq!(real.shutdowns + 1, model.shutdowns, "the thread of the task stays");
    assert_eq!(Observed { shutdowns: real.shutdowns, ..model }, real, "nothing but the shutdown differs");
  }
}
