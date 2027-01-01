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

//! Replays `specs/impl/tokio_dispatcher_end_impl.qnt` on the executor and a runtime that ends.
//!
//! The replay submits tasks, ends the one that runs longest, shuts the executor down and ends the
//! runtime. The workers do the rest by themselves. After each action the replay waits until each of
//! them rests, runs a task or has left, and then compares.
//!
//! A walk on workers that are tasks has a current-thread runtime that nobody drives, so it ends
//! before it has polled them. A walk on entered threads has such a runtime, or one with one worker
//! thread. Without another thread, a walk is replayed in a process that gets none.
//!
//! A walk on a pinned thread also lets the running task panic. The system then keeps its report
//! open until the walk ends it, so the replay sees what the executor does in the meantime.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet, VecDeque},
  panic::resume_unwind,
  path::Path,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_domain::executor::QueueRescue;
use fraktor_actor_port::{thread::ThreadNumbers, DispatcherExecutor, PanicPayload, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use tokio::runtime::{Builder, Handle, Runtime};

use super::run_queue_mbt_test::{walks, WAIT};
use crate::{
  dispatcher::{
    run_queue::RunQueue,
    thread_starter::ThreadStarter,
    tokio_dispatcher_executor::TokioDispatcherExecutor,
    worker::{report, Worker},
  },
  tests::{dilated, in_a_process_without_threads},
  wait::block_until,
};

const SPEC: &str = "specs/impl/tokio_dispatcher_end_impl.qnt";
const SEED: &str = "0x3601";
const WORKERS: usize = 2;
const WALKS: usize = 40;
/// The stack of a thread that the test starts where the system starts no other one.
const STACK: usize = 1 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Host {
  RuntimeTasks,
  EnteredThreads,
  PinnedThread,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Rescue {
  Ready,
  Retiring,
  Reserved,
}

/// What the replay compares once the workers rest.
#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Model")]
struct Observed {
  workers: usize,
  running: usize,
  waiting: usize,
  closed: bool,
  retiring: bool,
  rescued: bool,
  reporting: usize,
  started: usize,
  refused: usize,
  dropped: usize,
  walks: Option<Rc<RefCell<Vec<Walk>>>>,
}

#[derive(Deserialize)]
struct Model {
  workers: usize,
  running: usize,
  waiting: usize,
  closed: bool,
  rescue: Rescue,
  reporting: usize,
  seen: Seen,
}

#[derive(Deserialize)]
struct Seen {
  started: usize,
  refused: usize,
  dropped: usize,
}

impl From<Model> for Observed {
  fn from(model: Model) -> Self {
    Self {
      workers: model.workers,
      running: model.running,
      waiting: model.waiting,
      closed: model.closed,
      retiring: model.rescue == Rescue::Retiring,
      rescued: model.rescue == Rescue::Reserved,
      reporting: model.reporting,
      started: model.seen.started,
      refused: model.seen.refused,
      dropped: model.seen.dropped,
      walks: None,
    }
  }
}

/// The steps of a walk until it leaves the model, and how it does so.
#[derive(Clone, Debug, Default)]
struct Walk {
  actions: Vec<String>,
  divergence: Option<String>,
}

/// Always equal, because a replay stops at the first difference and would leave the later walks out.
/// The walk of the executor keeps its difference instead.
impl PartialEq for Observed {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.walks.is_none() { (self, other) } else { (other, self) };
    let fields = [
      ("workers", model.workers, real.workers),
      ("running", model.running, real.running),
      ("waiting", model.waiting, real.waiting),
      ("closed", usize::from(model.closed), usize::from(real.closed)),
      ("retiring", usize::from(model.retiring), usize::from(real.retiring)),
      ("rescued", usize::from(model.rescued), usize::from(real.rescued)),
      ("reporting", model.reporting, real.reporting),
      ("started", model.started, real.started),
      ("refused", model.refused, real.refused),
      ("dropped", model.dropped, real.dropped),
    ];
    let difference = fields.into_iter().find(|(_, model, real)| model != real);
    let mut walks = real.walks.as_ref().expect("the state of an executor").borrow_mut();
    let walk = walks.last_mut().expect("a walk has started");
    if let (Some((field, model, real)), None) = (difference, &walk.divergence) {
      let action = walk.actions.last().expect("a walk begins with an action");
      walk.divergence = Some(format!("{action}: {field}: expected {model}, got {real}"));
    }
    true
  }
}

/// What the replay breaks in the executor.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Flaw {
  None,
  /// The threads never hear of the end of the runtime.
  Unwatched,
  /// The last worker finds no thread to ask for.
  WithoutRescue,
  /// The shutdown ends the watch before it closes the queue.
  WatchEndsFirst,
  /// A pinned thread drops a panic unreported and goes on, as it did before #4056.
  DropsPanic,
  /// A pinned thread reports a panic before it gives its worker away.
  ReportsFirst,
  /// A pinned thread ends with its worker, and then reports.
  LosesWorker,
  /// A pinned thread that has reported ends, although no other one has its worker.
  EndsAfterReport,
}

/// The runtime that the threads of an executor enter.
#[derive(Clone, Copy)]
enum Kind {
  CurrentThread,
  OneWorker,
}

impl Kind {
  fn runtime(self) -> Runtime {
    match self {
      | Self::CurrentThread => Builder::new_current_thread().build(),
      | Self::OneWorker => Builder::new_multi_thread().worker_threads(1).build(),
    }
    .expect("a runtime")
  }
}

enum Event {
  /// The task with this number runs on the named thread until the sender is dropped, or panics when
  /// it gets something.
  Started(usize, String, Sender<()>),
  /// The named thread reports a panic until the sender is dropped.
  Reporting(String, Sender<()>),
  /// The executor gave the task up.
  Dropped,
}

struct Task {
  number: usize,
  events: Sender<Event>,
  /// Whether the drop of the task says that the executor gave it up.
  waits: Arc<AtomicBool>,
}

impl Task {
  fn run(&self) {
    self.waits.store(false, Ordering::SeqCst);
    // A task can use the runtime on each worker, also after the end of the runtime.
    drop(Handle::current().spawn(async {}));
    let (end, ends) = channel();
    drop(self.events.send(Event::Started(self.number, thread_name(), end)));
    if ends.recv().is_ok() {
      resume_unwind(Box::new("the task failed"));
    }
  }
}

impl Drop for Task {
  fn drop(&mut self) {
    if self.waits.load(Ordering::SeqCst) {
      drop(self.events.send(Event::Dropped));
    }
  }
}

fn thread_name() -> String {
  thread::current().name().unwrap_or_default().to_owned()
}

/// The system that numbers the threads, whose log takes until the walk ends it.
struct SlowLog {
  made: AtomicUsize,
  events: Mutex<Sender<Event>>,
}

impl ThreadNumbers for SlowLog {
  fn next_number(&self) -> usize {
    self.made.fetch_add(1, Ordering::SeqCst) + 1
  }

  fn uncaught(&self, thread_name: &str, payload: PanicPayload) -> Option<PanicPayload> {
    let (end, ends) = channel();
    let events = self.events.lock().expect("no thread panics here").clone();
    drop(events.send(Event::Reporting(thread_name.to_owned(), end)));
    ends.recv().expect_err("the walk drops the sender");
    Some(payload)
  }
}

struct EndScene {
  flaw: Flaw,
  kind: Kind,
  host: Host,
  /// Whether the system starts another thread.
  threads: bool,
  runtime: Option<Runtime>,
  executor: TokioDispatcherExecutor,
  events: Receiver<Event>,
  reports: Sender<Event>,
  /// The running tasks with their threads, the oldest one first.
  running: VecDeque<(String, Sender<()>)>,
  /// The threads whose task has panicked, and that have not reported it yet.
  failed: VecDeque<String>,
  /// The open reports, the oldest one first.
  reporting: VecDeque<Sender<()>>,
  submitted: usize,
  started: BTreeSet<usize>,
  refused: usize,
  dropped: usize,
  walks: Rc<RefCell<Vec<Walk>>>,
}

impl EndScene {
  fn new(flaw: Flaw, kind: Kind, (host, threads): (Host, bool), walks: Rc<RefCell<Vec<Walk>>>) -> Self {
    let runtime = if host == Host::RuntimeTasks { Kind::CurrentThread } else { kind }.runtime();
    let (reports, events) = channel();
    let log = Arc::new(SlowLog { made: AtomicUsize::new(0), events: Mutex::new(reports.clone()) });
    let executor = match host {
      | Host::PinnedThread => Self::pinned(flaw, threads, runtime.handle(), log),
      | _ => Self::executor(flaw, host, runtime.handle(), log),
    };
    Self {
      flaw,
      kind,
      host,
      threads,
      executor,
      runtime: Some(runtime),
      events,
      reports,
      running: VecDeque::new(),
      failed: VecDeque::new(),
      reporting: VecDeque::new(),
      submitted: 0,
      started: BTreeSet::new(),
      refused: 0,
      dropped: 0,
      walks,
    }
  }

  fn executor(flaw: Flaw, host: Host, handle: &Handle, log: Arc<dyn ThreadNumbers>) -> TokioDispatcherExecutor {
    let workers = WORKERS.try_into().expect("a number above zero");
    let runs = 1.try_into().expect("a number above zero");
    let threads = ThreadStarter::new(handle, "end", Some(&log), runs);
    match (host, flaw) {
      | (Host::RuntimeTasks, Flaw::WithoutRescue) => {
        let queue = Arc::new(RunQueue::new(WORKERS, None));
        (0..WORKERS).for_each(|_| drop(handle.spawn(Worker::new(Arc::clone(&queue), runs).work())));
        TokioDispatcherExecutor { queue, watch: None, refusal: None }
      },
      | (Host::RuntimeTasks, _) => TokioDispatcherExecutor::on_tasks(threads, workers),
      | (Host::EnteredThreads, Flaw::Unwatched) => {
        let queue = Arc::new(RunQueue::new(WORKERS, None).with_rescue(threads.clone()));
        (0..WORKERS).for_each(|_| threads.start(&queue).expect("a thread"));
        TokioDispatcherExecutor { queue, watch: None, refusal: None }
      },
      | _ => TokioDispatcherExecutor::on_threads(threads, workers),
    }
  }

  /// A pinned executor. Where the system starts no other thread, the test starts the first one, with a
  /// stack of its own.
  fn pinned(flaw: Flaw, threads: bool, handle: &Handle, log: Arc<dyn ThreadNumbers>) -> TokioDispatcherExecutor {
    let runs = 1.try_into().expect("a number above zero");
    let starter = ThreadStarter::new(handle, "end", Some(&log), runs);
    if flaw == Flaw::None && threads {
      return TokioDispatcherExecutor::on_thread(&starter);
    }
    let queue = Arc::new(RunQueue::new(1, None));
    let worker = if flaw == Flaw::DropsPanic { Worker::new(Arc::clone(&queue), runs) } else { starter.worker(&queue) };
    let work = move || {
      let _context = starter.handle.enter();
      match flaw {
        | Flaw::DropsPanic | Flaw::ReportsFirst => drop(block_until(worker.work(), None)),
        | Flaw::LosesWorker | Flaw::EndsAfterReport => end_with(worker, flaw, &*log),
        | _ => starter.run_pinned(worker),
      }
    };
    drop(thread::Builder::new().name("end-1".to_owned()).stack_size(STACK).spawn(work).expect("a thread"));
    TokioDispatcherExecutor { queue, watch: None, refusal: None }
  }

  fn submit(&mut self) {
    let waits = Arc::new(AtomicBool::new(true));
    let task = Task { number: self.submitted, events: self.reports.clone(), waits: Arc::clone(&waits) };
    self.submitted += 1;
    if let Err(refused) = self.executor.execute(Runnable::new(move || task.run())) {
      waits.store(false, Ordering::SeqCst);
      drop(refused);
      self.refused += 1;
    }
  }

  fn close(&mut self) {
    if self.flaw == Flaw::WatchEndsFirst {
      self.executor.queue.retire();
      self.await_rest();
    }
    self.executor.shutdown();
  }

  /// Lets the running task of the pinned thread panic.
  fn fail(&mut self) {
    let (thread, end) = self.running.pop_front().expect("a task runs");
    if self.flaw != Flaw::DropsPanic {
      self.failed.push_back(thread);
    }
    end.send(()).expect("the task waits");
  }

  fn note(&mut self, event: Event) {
    match event {
      | Event::Started(number, thread, end) => {
        assert!(self.started.insert(number), "task {number} runs a second time");
        self.running.push_back((thread, end));
      },
      | Event::Reporting(thread, end) => {
        assert_eq!(Some(thread), self.failed.pop_front(), "the thread of the task reports under its own name");
        self.reporting.push_back(end);
      },
      | Event::Dropped => self.dropped += 1,
    }
  }

  /// Waits until each worker rests, runs a task or has left.
  fn await_rest(&mut self) {
    let limit = Instant::now() + dilated(WAIT);
    while !self.is_at_rest() {
      assert!(Instant::now() < limit, "the workers do not come to rest: {:?}", self.walks.borrow().last());
      thread::sleep(dilated(Duration::from_micros(50)));
    }
  }

  fn is_at_rest(&mut self) -> bool {
    while let Ok(event) = self.events.try_recv() {
      self.note(event);
    }
    let queue = self.executor.queue.lock();
    if self.host == Host::RuntimeTasks && self.runtime.is_some() {
      return true;
    }
    if !self.failed.is_empty() {
      return false;
    }
    if queue.workers == 0 {
      return true;
    }
    // A thread that keeps its worker while it reports has not told the queue yet that its task is over.
    let keeps_worker = !self.threads || self.flaw == Flaw::ReportsFirst;
    let busy = self.running.len() + usize::from(keeps_worker && !self.reporting.is_empty());
    let served = queue.tasks.is_empty() || queue.running == queue.workers;
    queue.running == busy && queue.running + queue.resting == queue.workers && served
  }

  fn play(&mut self, action: &str, host: Option<Host>) {
    match action {
      | "start" | "startWithoutThreads" | "startPinned" | "startPinnedWithoutThreads" => {
        let host = if action.contains("Pinned") { Host::PinnedThread } else { host.unwrap_or(Host::RuntimeTasks) };
        let threads = !action.ends_with("WithoutThreads");
        *self = Self::new(self.flaw, self.kind, (host, threads), Rc::clone(&self.walks));
      },
      | "submit" | "mutantWaitForLast" => self.submit(),
      | "finish" => drop(self.running.pop_front().expect("a task runs")),
      | "failTask" | "mutantReportFirst" | "mutantHandOverLost" => self.fail(),
      | "endReport" | "mutantKeptWorkerLeaves" => drop(self.reporting.pop_front().expect("a report is open")),
      | "close" | "mutantCloseRetires" => self.close(),
      | "endRuntime" | "mutantEndUnheard" | "mutantEndDropsTasks" => drop(self.runtime.take()),
      | "rest" => {},
      | other => panic!("unexpected action {other}"),
    }
    self.await_rest();
  }
}

/// Ends the current thread with `worker` once a task has panicked, as `flaw` says.
fn end_with(worker: Worker, flaw: Flaw, log: &dyn ThreadNumbers) {
  let Some((worker, payload)) = block_until(worker.work_until_panic(), None).flatten() else {
    return;
  };
  let kept = (flaw == Flaw::EndsAfterReport).then_some(worker);
  report(log, payload);
  drop(kept);
}

impl Drop for EndScene {
  fn drop(&mut self) {
    // A task ends once its sender is gone, and so does a report.
    self.running.clear();
    self.reporting.clear();
    self.executor.shutdown();
  }
}

impl ReplayDriver for EndScene {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if action.starts_with("start") {
      self.walks.borrow_mut().push(Walk::default());
    }
    if let Some(walk) = self.walks.borrow_mut().last_mut() {
      if walk.divergence.is_some() {
        // What comes after the divergence says nothing.
        return Ok(());
      }
      walk.actions.push(action.to_owned());
    }
    let host = step.nondet_pick("host").map(|picked| Host::deserialize(picked.clone())).transpose()?;
    self.play(action, host);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let queue = self.executor.queue.lock();
    Ok(Observed {
      workers: queue.workers,
      running: self.running.len(),
      waiting: queue.tasks.len(),
      closed: queue.closed,
      retiring: queue.rescue == QueueRescue::Retiring,
      rescued: queue.rescue.is_reserved(),
      reporting: self.reporting.len(),
      started: self.started.len(),
      refused: self.refused,
      dropped: self.dropped,
      walks: Some(Rc::clone(&self.walks)),
    })
  }
}

impl Driver for EndScene {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<EndScene> for Observed {
  fn from_driver(scene: &EndScene) -> QuintResult<Self> {
    scene.observe_state()
  }
}

/// Replays walks of `step` from `init` on the executor with `flaw`, each until it leaves the model.
fn replay(mode: ReplayMode, (init, step): (&str, &str), flaw: Flaw, kind: Kind) -> Vec<Walk> {
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: None,
      init: Some(init.to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(WALKS),
      max_steps: Some(12),
      seed: SEED.to_owned(),
    },
  };
  let played = Rc::<RefCell<Vec<Walk>>>::default();
  let scene = EndScene::new(flaw, kind, (Host::RuntimeTasks, true), Rc::clone(&played));
  let verdict = match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, scene),
    | ReplayMode::Live => run_test(scene, config),
  };
  verdict.unwrap_or_else(|error| panic!("{init} {step}: the replay stopped: {error:#}"));
  let played = played.take();
  assert!(!played.is_empty(), "{init} {step}: no walk was played");
  played
}

fn assert_each_follows(walk: (&str, &str), played: &[Walk]) {
  let left: Vec<_> = played.iter().filter(|walk| walk.divergence.is_some()).collect();
  assert!(left.is_empty(), "{walk:?}: the executor leaves its model: {left:#?}");
}

fn assert_follows(mode: ReplayMode) {
  for kind in [Kind::CurrentThread, Kind::OneWorker] {
    for walk in [("start", "step"), ("start", "retirementStep"), ("startPinned", "step")] {
      assert_each_follows(walk, &replay(mode, walk, Flaw::None, kind));
    }
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn the_end_of_a_tokio_dispatcher_follows_its_model() {
  assert_follows(walks());
}

#[test]
fn the_end_of_a_tokio_dispatcher_follows_the_cached_walks() {
  assert_follows(ReplayMode::Cache);
}

/// The test is the only thread, and the system starts no other one.
#[test]
#[cfg_attr(not(unix), ignore = "the test harness has no thread for the test in the second process")]
fn the_end_of_a_tokio_dispatcher_without_another_thread_follows_the_cached_walks() {
  if !in_a_process_without_threads(
    "dispatcher::run_queue::tests::run_queue_end_mbt_test::the_end_of_a_tokio_dispatcher_without_another_thread_follows_the_cached_walks",
  ) {
    return;
  }
  for init in ["startWithoutThreads", "startPinnedWithoutThreads"] {
    let walk = (init, "step");
    assert_each_follows(walk, &replay(ReplayMode::Cache, walk, Flaw::None, Kind::CurrentThread));
  }
}

/// A replay that has to leave the model: its step, what is broken in the executor, and how many of its
/// walks first leave the model in which way. Each other walk follows the model to its end.
type Control = (&'static str, Flaw, &'static [(&'static str, usize)]);

/// The failed start of a thread must not take the worker of a pinned executor along.
#[test]
#[cfg_attr(not(unix), ignore = "the test harness has no thread for the test in the second process")]
fn a_pinned_thread_that_ends_without_another_one_leaves_the_cached_walks() {
  if !in_a_process_without_threads(
    "dispatcher::run_queue::tests::run_queue_end_mbt_test::a_pinned_thread_that_ends_without_another_one_leaves_the_cached_walks",
  ) {
    return;
  }
  for control in &BROKEN_WITHOUT_THREADS {
    assert_leaves("startPinnedWithoutThreads", control, Kind::CurrentThread);
  }
}

/// Counts how each walk first leaves the model. A walk that takes an action of a broken model must not
/// follow it.
///
/// The controls play cached walks only, because quint-connect plays new ones in any order.
fn assert_leaves(init: &str, &(step, flaw, expected): &Control, kind: Kind) {
  let played = replay(ReplayMode::Cache, (init, step), flaw, kind);
  assert_eq!(played.len(), WALKS, "{init} {step}: each walk is played");
  let mut found = BTreeMap::new();
  for walk in &played {
    let broken = walk.actions.iter().find(|action| action.starts_with("mutant"));
    match &walk.divergence {
      | Some(divergence) => *found.entry(divergence.as_str()).or_insert(0) += 1,
      | None => assert_eq!(broken, None, "{init} {step}: the executor follows a broken model: {walk:?}"),
    }
  }
  assert_eq!(found, expected.iter().copied().collect(), "{init} {step}: how the walks first leave the model");
}

fn assert_all_leave(init: &str, controls: &[Control]) {
  for control in controls {
    for kind in [Kind::CurrentThread, Kind::OneWorker] {
      assert_leaves(init, control, kind);
    }
  }
}

const BROKEN_EXECUTORS: [Control; 3] = [
  (
    "step",
    Flaw::Unwatched,
    &[("endRuntime: retiring: expected 1, got 0", 4), ("endRuntime: workers: expected 1, got 2", 5)],
  ),
  ("step", Flaw::WithoutRescue, &[("endRuntime: workers: expected 1, got 0", 15)]),
  (
    "step",
    Flaw::WatchEndsFirst,
    &[("close: rescued: expected 0, got 1", 6), ("close: retiring: expected 0, got 1", 12)],
  ),
];

const BROKEN_MODELS: [Control; 4] = [
  ("mutantStepWaitForLast", Flaw::None, &[("mutantWaitForLast: workers: expected 1, got 2", 1)]),
  (
    "mutantStepEndUnheard",
    Flaw::None,
    &[("mutantEndUnheard: retiring: expected 0, got 1", 3), ("mutantEndUnheard: workers: expected 2, got 1", 9)],
  ),
  ("mutantStepEndDropsTasks", Flaw::None, &[("mutantEndDropsTasks: workers: expected 0, got 1", 3)]),
  ("mutantStepCloseRetires", Flaw::None, &[("mutantCloseRetires: rescued: expected 1, got 0", 8)]),
];

/// A panic happens in 18 of the walks. The thread that loses its worker then follows the model only
/// where the executor is closed and has no task left.
const BROKEN_PINNED_EXECUTORS: [Control; 3] = [
  ("step", Flaw::DropsPanic, &[("failTask: reporting: expected 1, got 0", 18)]),
  (
    "step",
    Flaw::ReportsFirst,
    &[
      ("close: workers: expected 0, got 1", 2),
      ("failTask: running: expected 1, got 0", 4),
      ("failTask: workers: expected 0, got 1", 6),
      ("submit: running: expected 1, got 0", 6),
    ],
  ),
  ("step", Flaw::LosesWorker, &[("failTask: workers: expected 1, got 0", 12)]),
];

const BROKEN_PINNED_MODELS: [Control; 2] = [
  ("mutantStepReportFirst", Flaw::None, &[("mutantReportFirst: running: expected 0, got 1", 6)]),
  ("mutantStepHandOverLost", Flaw::None, &[("mutantHandOverLost: workers: expected 0, got 1", 6)]),
];

const BROKEN_WITHOUT_THREADS: [Control; 2] = [
  ("step", Flaw::EndsAfterReport, &[("endReport: workers: expected 1, got 0", 11)]),
  ("mutantStepKeptWorkerLeaves", Flaw::None, &[("mutantKeptWorkerLeaves: workers: expected 0, got 1", 4)]),
];

fn assert_broken_executors_leave() {
  assert_all_leave("start", &BROKEN_EXECUTORS);
  assert_all_leave("startPinned", &BROKEN_PINNED_EXECUTORS);
}

fn assert_leaves_broken_models() {
  assert_all_leave("start", &BROKEN_MODELS);
  assert_all_leave("startPinned", &BROKEN_PINNED_MODELS);
}

#[test]
#[ignore = "cached quint-connect MBT negative control (runs via xtask replay-pool)"]
fn a_broken_end_of_a_tokio_dispatcher_leaves_the_model() {
  assert_broken_executors_leave();
}

#[test]
#[ignore = "cached quint-connect MBT negative control (runs via xtask replay-pool)"]
fn the_end_of_a_tokio_dispatcher_leaves_broken_models() {
  assert_leaves_broken_models();
}

#[test]
fn broken_ends_of_a_tokio_dispatcher_leave_the_cached_walks() {
  assert_broken_executors_leave();
  assert_leaves_broken_models();
}
