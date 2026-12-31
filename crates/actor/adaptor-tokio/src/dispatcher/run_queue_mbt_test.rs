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

//! Replays `specs/impl/tokio_dispatcher_impl.qnt` on the workers and the queue of the executor.
//!
//! The workers are tasks of a runtime with two threads. A worker takes its next [`Worker::step`]
//! when the replay says so, and each task it runs stays on its thread until the replay ends it. So
//! the replay decides what happens between two steps, and everything inside a step, a submission
//! and a ring is the code of the executor and of Tokio.
//!
//! Its walks leave out what Tokio does to a worker behind a blocked thread.
//! `run_queue_free_mbt_test.rs` replays that, on workers that nobody leads. Here [`receive`] wakes
//! a thread that Tokio lets sleep beside such a worker.

use std::{
  cell::RefCell,
  collections::BTreeMap,
  env,
  panic::resume_unwind,
  path::Path,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{channel, Receiver, RecvTimeoutError, Sender},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_port::{DispatcherExecutor, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use tokio::{
  runtime::{Builder, Handle, Runtime},
  sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
};

use crate::{
  dispatcher::{
    run_queue::RunQueue,
    tokio_dispatcher_executor::TokioDispatcherExecutor,
    worker::{Phase as Next, Worker},
  },
  tests::{dilated, wait_until, Bedtime},
};

const SPEC: &str = "specs/impl/tokio_dispatcher_impl.qnt";
const SEED: &str = "0x2298";
/// `RUNS_PER_YIELD` of the model.
pub(super) const RUNS_PER_YIELD: u32 = 2;
/// How long an answer may take that has to come.
pub(super) const WAIT: Duration = Duration::from_secs(10);
/// How long a rung worker may take to get to a thread before it counts as stuck.
pub(super) const WAKE: Duration = Duration::from_secs(1);
/// How long an answer may take before the replay wakes a thread for it.
const ROUND: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
pub(super) enum Phase {
  Looking,
  Idle,
  Resting,
  Rung,
  InSlot,
  Running,
  Yielding,
  Stranded,
  Left,
}

/// What the replay compares.
#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Model")]
struct Observed {
  phases: BTreeMap<i64, Phase>,
  waiting: usize,
  closed: bool,
  started: usize,
  refused: usize,
  dropped: usize,
  full: bool,
  watch: Option<Rc<RefCell<Watch>>>,
}

#[derive(Deserialize)]
pub(super) struct Model {
  pub(super) workers: BTreeMap<i64, ModelWorker>,
  pub(super) waiting: usize,
  pub(super) closed: bool,
  pub(super) watched: bool,
  pub(super) seen: Seen,
}

#[derive(Deserialize)]
pub(super) struct ModelWorker {
  pub(super) phase: Phase,
  counted: bool,
}

#[derive(Deserialize)]
pub(super) struct Seen {
  pub(super) started: usize,
  pub(super) refused: usize,
  dropped: usize,
}

impl From<Model> for Observed {
  fn from(model: Model) -> Self {
    Self {
      full: model.workers.values().all(|worker| worker.counted || worker.phase == Phase::Left),
      phases: model.workers.into_iter().map(|(id, worker)| (id, worker.phase)).collect(),
      waiting: model.waiting,
      closed: model.closed,
      started: model.seen.started,
      refused: model.seen.refused,
      dropped: model.seen.dropped,
      watch: None,
    }
  }
}

/// The action of the replay, and how the executor first left the model.
#[derive(Debug, Default)]
pub(super) struct Watch {
  pub(super) action: String,
  divergence: Option<String>,
}

impl Watch {
  /// Keeps the first divergence, with the action that led to it.
  pub(super) fn note(&mut self, divergence: &str) {
    let named = format!("{}: {divergence}", self.action);
    self.divergence.get_or_insert(named);
  }
}

impl Observed {
  /// Names the first field of the model that `real` does not have.
  fn differs_from(&self, real: &Self) -> Option<String> {
    let phase = self.phases.iter().find(|(id, phase)| real.phases.get(id) != Some(phase));
    if let Some((id, model)) = phase {
      return Some(format!("worker {id}: expected {model:?}, got {:?}", real.phases[id]));
    }
    let counts = [
      ("waiting", self.waiting, real.waiting),
      ("started", self.started, real.started),
      ("refused", self.refused, real.refused),
      ("dropped", self.dropped, real.dropped),
      ("closed", usize::from(self.closed), usize::from(real.closed)),
      ("full", usize::from(self.full), usize::from(real.full)),
    ];
    let (field, model, real) = counts.into_iter().find(|(_, model, real)| model != real)?;
    Some(format!("{field}: expected {model}, got {real}"))
  }
}

impl PartialEq for Observed {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.watch.is_none() { (self, other) } else { (other, self) };
    let Some(divergence) = model.differs_from(real) else {
      return true;
    };
    if let Some(watch) = &real.watch {
      watch.borrow_mut().note(&divergence);
    }
    false
  }
}

/// What the replay breaks in the executor.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Flaw {
  None,
  /// A worker rests without looking at the queue a second time.
  SettlesBlindly,
  /// A ring leaves the worker in the slot of the thread that rings.
  RingsIntoSlot,
}

enum Order {
  Step,
  RestBlindly,
}

enum Command {
  Submit,
  End,
  Panic,
}

enum Event {
  /// The worker has taken its step.
  Stepped(i64, Next),
  /// The worker runs a task, which obeys `commands`.
  Started(i64, Sender<Command>),
  Submitted(bool),
  Dropped,
}

/// A task that runs until the replay ends it, or is dropped.
struct Task {
  executor: Arc<TokioDispatcherExecutor>,
  events: Sender<Event>,
  /// Whether the drop of the task says that the executor gave it up.
  waits: Arc<AtomicBool>,
}

impl Task {
  fn submit(executor: &Arc<TokioDispatcherExecutor>, events: &Sender<Event>) -> bool {
    let waits = Arc::new(AtomicBool::new(true));
    let mut task = Self { executor: Arc::clone(executor), events: events.clone(), waits: Arc::clone(&waits) };
    let Err(refused) = executor.execute(Runnable::new(move || task.run())) else {
      return true;
    };
    waits.store(false, Ordering::SeqCst);
    drop(refused);
    false
  }

  fn run(&mut self) {
    self.waits.store(false, Ordering::SeqCst);
    let worker = CURRENT.with(|current| *current.borrow());
    let (commands, received) = channel();
    self.report(Event::Started(worker, commands));
    while let Ok(command) = received.recv() {
      match command {
        | Command::Submit => self.report(Event::Submitted(Self::submit(&self.executor, &self.events))),
        | Command::End => return,
        | Command::Panic => resume_unwind(Box::new("the task panics")),
      }
    }
  }

  /// The replay may be over.
  fn report(&self, event: Event) {
    drop(self.events.send(event));
  }
}

impl Drop for Task {
  fn drop(&mut self) {
    if self.waits.load(Ordering::SeqCst) {
      self.report(Event::Dropped);
    }
  }
}

thread_local! {
  /// The worker whose step this thread takes.
  static CURRENT: RefCell<i64> = const { RefCell::new(0) };
}

/// Takes the steps of `worker` that the replay orders.
async fn follow(id: i64, mut worker: Worker, mut orders: UnboundedReceiver<Order>, events: Sender<Event>) {
  // A worker that rests waits for its ring right away.
  while let Some(order) = if worker.phase == Next::Resting { Some(Order::Step) } else { orders.recv().await } {
    let next = match order {
      | Order::Step => {
        CURRENT.with(|current| *current.borrow_mut() = id);
        worker.step().await
      },
      | Order::RestBlindly => {
        // `RunQueue::rest` without the look at the tasks.
        let mut state = worker.queue.lock();
        worker.call.as_mut().enable();
        state.resting += 1;
        drop(state);
        worker.phase = Next::Resting;
        Next::Resting
      },
    };
    if next == Next::Done {
      drop(worker);
      drop(events.send(Event::Stepped(id, next)));
      return;
    }
    drop(events.send(Event::Stepped(id, next)));
  }
}

/// Waits for the next message of the threads of `runtime`, and returns `None` if there is none in
/// time.
///
/// A thread of Tokio that finds no work while another one searches falls asleep without a last look
/// at the queues. Tokio wakes nobody for a task that becomes ready just then. When the searching
/// thread goes on to block, that task waits for its end (#3321). So an empty task wakes the sleeper
/// after each round, as the lookout of the executor does. It rings no worker, and it gets none out
/// of the slot of a blocked thread.
fn receive<T>(runtime: &Runtime, received: &Receiver<T>, limit: Duration) -> Option<T> {
  let end = Instant::now() + dilated(limit);
  loop {
    let left = end.saturating_duration_since(Instant::now());
    match received.recv_timeout(left.min(dilated(ROUND))) {
      | Ok(message) => return Some(message),
      | Err(RecvTimeoutError::Timeout) if !left.is_zero() => drop(runtime.spawn(async {})),
      | Err(_) => return None,
    }
  }
}

/// Returns once a thread of `runtime` has run an empty task.
///
/// While a task holds one of two threads, a worker that rests is suspended then: the thread that it
/// rests on is the only one that can run the empty task, and it does so after the step. A worker
/// that is still in its step would not be put into the slot of the thread that rings.
pub(super) fn run_empty_task(runtime: &Runtime) {
  let (done, ends) = channel();
  drop(runtime.spawn(async move { done.send(()) }));
  receive(runtime, &ends, WAIT).expect("the empty task ends");
}

struct Seat {
  phase: Phase,
  orders: UnboundedSender<Order>,
  task: Option<Sender<Command>>,
}

struct Scene {
  flaw: Flaw,
  runtime: Option<Runtime>,
  executor: Arc<TokioDispatcherExecutor>,
  seats: BTreeMap<i64, Seat>,
  events: Receiver<Event>,
  reports: Sender<Event>,
  started: usize,
  refused: usize,
  dropped: usize,
  watch: Rc<RefCell<Watch>>,
}

impl Scene {
  fn new(flaw: Flaw, watch: Rc<RefCell<Watch>>) -> Self {
    Self::on(Builder::new_multi_thread().worker_threads(2).build().expect("a runtime"), flaw, watch)
  }

  fn on(runtime: Runtime, flaw: Flaw, watch: Rc<RefCell<Watch>>) -> Self {
    let handle = (flaw != Flaw::RingsIntoSlot).then(|| runtime.handle().clone());
    let queue = Arc::new(RunQueue::new(2, handle));
    let (reports, events) = channel();
    let seats = [1, 2].map(|id| (id, Self::seat(id, &queue, runtime.handle(), &reports))).into();
    let executor = Arc::new(TokioDispatcherExecutor { queue, watch: None, refusal: None });
    Self { flaw, runtime: Some(runtime), executor, seats, events, reports, started: 0, refused: 0, dropped: 0, watch }
  }

  fn seat(id: i64, queue: &Arc<RunQueue>, runtime: &Handle, reports: &Sender<Event>) -> Seat {
    let runs = RUNS_PER_YIELD.try_into().expect("a number above zero");
    let (orders, received) = unbounded_channel();
    drop(runtime.spawn(follow(id, Worker::new(Arc::clone(queue), runs), received, reports.clone())));
    Seat { phase: Phase::Looking, orders, task: None }
  }

  fn runtime(&self) -> &Runtime {
    self.runtime.as_ref().expect("the runtime has not ended")
  }

  fn seat_of(&mut self, id: i64) -> &mut Seat {
    self.seats.get_mut(&id).expect("a worker")
  }

  /// Waits for the next event, and returns whether one came.
  fn take(&mut self, limit: Duration) -> bool {
    let Some(event) = receive(self.runtime(), &self.events, limit) else {
      return false;
    };
    match event {
      | Event::Started(id, commands) => {
        self.started += 1;
        let seat = self.seat_of(id);
        seat.phase = Phase::Running;
        seat.task = Some(commands);
      },
      | Event::Stepped(id, next) => self.stepped(id, next),
      | Event::Submitted(taken) => self.refused += usize::from(!taken),
      | Event::Dropped => self.dropped += 1,
    }
    true
  }

  fn stepped(&mut self, id: i64, next: Next) {
    let seat = self.seat_of(id);
    seat.phase = match (seat.phase, next) {
      | (Phase::Resting, Next::Looking) => Phase::Rung,
      | (_, Next::Looking) => Phase::Looking,
      | (_, Next::Idle) => Phase::Idle,
      | (_, Next::Resting) => Phase::Resting,
      | (_, Next::Yielding) => Phase::Yielding,
      | (_, Next::Done) => Phase::Left,
    };
  }

  fn await_event(&mut self) {
    assert!(self.take(WAIT), "{}: no answer", self.watch.borrow().action);
  }

  fn order(&mut self, id: i64, order: Order) {
    self.seat_of(id).orders.send(order).expect("the worker follows");
    self.await_event();
  }

  fn command(&mut self, id: i64, command: Command) {
    self.seat_of(id).task.as_ref().expect("the worker runs a task").send(command).expect("the task obeys");
    self.await_event();
  }

  fn end(&mut self, id: i64, command: Command) {
    self.command(id, command);
    self.seat_of(id).task = None;
  }

  /// Lets `act` ring, and waits until every worker that was rung has got to a thread.
  fn ring(&mut self, act: impl FnOnce(&mut Self)) {
    let before = self.resting();
    act(self);
    for _ in self.resting()..before {
      if !self.take(WAKE) {
        let stuck = self.seats.values_mut().find(|seat| seat.phase == Phase::Resting);
        stuck.expect("a rung worker").phase = Phase::InSlot;
      }
    }
  }

  fn resting(&self) -> usize {
    self.executor.queue.lock().resting
  }

  fn submit(&mut self) {
    let taken = Task::submit(&self.executor, &self.reports);
    self.refused += usize::from(!taken);
  }

  fn settle(&mut self, id: i64) {
    let order = if self.flaw == Flaw::SettlesBlindly { Order::RestBlindly } else { Order::Step };
    self.order(id, order);
  }

  fn play(&mut self, action: &str, id: i64) {
    match action {
      | "start" => *self = Self::new(self.flaw, Rc::clone(&self.watch)),
      | "submit" | "mutantSubmitSilently" | "mutantTakeAfterClose" => self.ring(Self::submit),
      | "submitInside" | "mutantRingIntoSlot" => {
        if self.resting() > 0 {
          run_empty_task(self.runtime());
        }
        self.ring(|scene| scene.command(id, Command::Submit));
      },
      | "look" => self.order(id, Order::Step),
      | "settle" | "mutantSettleBlindly" => self.settle(id),
      // The thread took the worker up when it was rung.
      | "wake" => self.seat_of(id).phase = Phase::Looking,
      | "goOn" => self.order(id, Order::Step),
      | "finish" | "mutantFinishWithoutYield" => self.end(id, Command::End),
      | "panicIn" => self.end(id, Command::Panic),
      | "close" => self.ring(|scene| scene.executor.shutdown()),
      | other => panic!("unexpected action {other}"),
    }
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    // A task ends once nobody can command it.
    self.seats.clear();
    self.executor.shutdown();
    if let Some(runtime) = self.runtime.take() {
      runtime.shutdown_background();
    }
  }
}

impl ReplayDriver for Scene {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    action.clone_into(&mut self.watch.borrow_mut().action);
    let picked = if action.starts_with("mutant") { "broken" } else { "w" };
    let id = step.nondet_pick(picked).map(|picked| i64::deserialize(picked.clone())).transpose()?.unwrap_or_default();
    self.play(action, id);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let full = self.executor.is_at_full_throttle();
    let queue = self.executor.queue.lock();
    Ok(Observed {
      phases: self.seats.iter().map(|(id, seat)| (*id, seat.phase)).collect(),
      waiting: queue.tasks.len(),
      closed: queue.closed,
      started: self.started,
      refused: self.refused,
      dropped: self.dropped,
      full,
      watch: Some(Rc::clone(&self.watch)),
    })
  }
}

impl Driver for Scene {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Scene> for Observed {
  fn from_driver(scene: &Scene) -> QuintResult<Self> {
    scene.observe_state()
  }
}

/// The walks of the positive replay: the cached ones, unless the environment asks for new ones.
pub(super) fn walks() -> ReplayMode {
  env::var_os(ReplayMode::ENV_VAR)
    .map_or(ReplayMode::Cache, |_| ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE"))
}

/// Where the walks of `step` come from.
pub(super) fn config_of(step: &str) -> Config<RunConfig> {
  Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: None,
      init: Some("start".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(40),
      max_steps: Some(30),
      seed: SEED.to_owned(),
    },
  }
}

/// Replays walks of `step`, and names how the executor with `flaw` first leaves them.
///
/// The controls play cached walks only, because quint-connect plays new ones in any order.
fn replay(mode: ReplayMode, step: &str, flaw: Flaw) -> Result<(), String> {
  let watch = Rc::new(RefCell::new(Watch::default()));
  let (config, scene) = (config_of(step), Scene::new(flaw, Rc::clone(&watch)));
  let verdict = match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, scene),
    | ReplayMode::Live => run_test(scene, config),
  };
  outcome(step, verdict, &watch)
}

/// The first divergence of a replay that ended with `verdict`.
pub(super) fn outcome(step: &str, verdict: QuintResult, watch: &RefCell<Watch>) -> Result<(), String> {
  match (verdict, watch.borrow_mut().divergence.take()) {
    | (Ok(()), None) => Ok(()),
    | (Err(_), Some(divergence)) => Err(divergence),
    | (verdict, _) => panic!("{step}: the replay stopped without a divergence: {verdict:?}"),
  }
}

fn assert_follows(mode: ReplayMode) {
  for step in ["ledStep", "openStep"] {
    if let Err(divergence) = replay(mode, step, Flaw::None) {
      panic!("{step}: the executor leaves its model: {divergence}");
    }
  }
}

fn assert_broken_executors_leave() {
  for (flaw, divergence) in [
    (Flaw::SettlesBlindly, "settle: worker 1: expected Looking, got Resting"),
    (Flaw::RingsIntoSlot, "submitInside: worker 2: expected Rung, got InSlot"),
  ] {
    let verdict = replay(ReplayMode::Cache, "openStep", flaw);
    assert_eq!(verdict, Err(divergence.to_owned()));
  }
}

fn assert_leaves_broken_models() {
  for (step, divergence) in [
    ("settleBlindlyStep", "mutantSettleBlindly: worker 1: expected Resting, got Looking"),
    ("ringIntoSlotStep", "mutantRingIntoSlot: worker 1: expected InSlot, got Rung"),
    ("submitSilentlyStep", "mutantSubmitSilently: worker 1: expected Resting, got Rung"),
    ("takeAfterCloseStep", "mutantTakeAfterClose: waiting: expected 2, got 1"),
    ("finishWithoutYieldStep", "mutantFinishWithoutYield: worker 1: expected Looking, got Yielding"),
  ] {
    let verdict = replay(ReplayMode::Cache, step, Flaw::None);
    assert_eq!(verdict, Err(divergence.to_owned()), "{step}");
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn tokio_dispatcher_follows_its_model() {
  assert_follows(walks());
}

#[test]
#[ignore = "cached quint-connect MBT negative control (runs via xtask replay-pool)"]
fn a_broken_tokio_dispatcher_leaves_the_model() {
  assert_broken_executors_leave();
}

#[test]
#[ignore = "cached quint-connect MBT negative control (runs via xtask replay-pool)"]
fn tokio_dispatcher_leaves_broken_models() {
  assert_leaves_broken_models();
}

#[test]
fn tokio_dispatcher_follows_its_cached_walks() {
  assert_follows(ReplayMode::Cache);
}

#[test]
fn broken_tokio_dispatchers_leave_the_cached_walks() {
  assert_broken_executors_leave();
  assert_leaves_broken_models();
}

/// Leads two workers through `setup` on one thread of a runtime, which ends up blocked in a task.
/// The other thread has found no work and falls asleep as soon as the runtime has something for it
/// again. Then `action` still takes `other`, the worker without a task, to `phase`.
fn assert_goes_on_beside_a_sleeper(setup: &[(&str, i64)], (action, id): (&str, i64), (other, phase): (i64, Phase)) {
  let (runtime, [go_first, go_second]) = Bedtime::runtime();
  let metrics = runtime.metrics();
  let mut scene = Scene::on(runtime, Flaw::None, Rc::default());
  drop(go_first);
  let play = |scene: &mut Scene, action: &str, id| {
    action.clone_into(&mut scene.watch.borrow_mut().action);
    scene.play(action, id);
  };
  setup.iter().for_each(|(action, id)| play(&mut scene, action, *id));
  let sleeper = thread::spawn(move || {
    wait_until("nothing comes for the last thread", || metrics.global_queue_depth() > 0);
    drop(go_second);
  });
  play(&mut scene, action, id);
  sleeper.join().expect("the last thread falls asleep");
  assert_eq!(scene.seats[&other].phase, phase, "{action}");
}

#[test]
fn an_order_reaches_its_worker_when_the_last_thread_falls_asleep() {
  let setup = [("look", 2), ("submit", 0), ("settle", 2), ("look", 1)];
  assert_goes_on_beside_a_sleeper(&setup, ("look", 2), (2, Phase::Idle));
}

/// Worker 1 is rung first and runs a task, and worker 2 rests.
const ONE_RUNS_AND_ONE_RESTS: [(&str, i64); 7] =
  [("look", 1), ("settle", 1), ("look", 2), ("settle", 2), ("submit", 0), ("wake", 1), ("look", 1)];

#[test]
fn a_ring_reaches_its_worker_when_the_last_thread_falls_asleep() {
  assert_goes_on_beside_a_sleeper(&ONE_RUNS_AND_ONE_RESTS, ("submit", 0), (2, Phase::Rung));
}

#[test]
fn a_ring_from_inside_reaches_its_worker_when_the_last_thread_falls_asleep() {
  assert_goes_on_beside_a_sleeper(&ONE_RUNS_AND_ONE_RESTS, ("submitInside", 1), (2, Phase::Rung));
}
