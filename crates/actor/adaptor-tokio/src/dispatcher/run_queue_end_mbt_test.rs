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

use std::{
  cell::RefCell,
  collections::{BTreeSet, VecDeque},
  path::Path,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{channel, Receiver, Sender},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_domain::executor::QueueRescue;
use fraktor_actor_port::{DispatcherExecutor, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use tokio::runtime::{Builder, Handle, Runtime};

use super::run_queue_mbt_test::{outcome, walks, Watch, WAIT};
use crate::{
  dispatcher::{
    run_queue::RunQueue, thread_starter::ThreadStarter, tokio_dispatcher_executor::TokioDispatcherExecutor,
    worker::Worker,
  },
  tests::{dilated, in_a_process_without_threads},
};

const SPEC: &str = "specs/impl/tokio_dispatcher_end_impl.qnt";
const SEED: &str = "0x3601";
const WORKERS: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Host {
  RuntimeTasks,
  EnteredThreads,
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
  started: usize,
  refused: usize,
  dropped: usize,
  watch: Option<Rc<RefCell<Watch>>>,
}

#[derive(Deserialize)]
struct Model {
  workers: usize,
  running: usize,
  waiting: usize,
  closed: bool,
  rescue: Rescue,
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
      started: model.seen.started,
      refused: model.seen.refused,
      dropped: model.seen.dropped,
      watch: None,
    }
  }
}

impl PartialEq for Observed {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.watch.is_none() { (self, other) } else { (other, self) };
    let fields = [
      ("workers", model.workers, real.workers),
      ("running", model.running, real.running),
      ("waiting", model.waiting, real.waiting),
      ("closed", usize::from(model.closed), usize::from(real.closed)),
      ("retiring", usize::from(model.retiring), usize::from(real.retiring)),
      ("rescued", usize::from(model.rescued), usize::from(real.rescued)),
      ("started", model.started, real.started),
      ("refused", model.refused, real.refused),
      ("dropped", model.dropped, real.dropped),
    ];
    let Some((field, model, real_value)) = fields.into_iter().find(|(_, model, real)| model != real) else {
      return true;
    };
    if let Some(watch) = &real.watch {
      watch.borrow_mut().note(&format!("{field}: expected {model}, got {real_value}"));
    }
    false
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
  /// The task with this number runs until the sender is dropped.
  Started(usize, Sender<()>),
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
    drop(self.events.send(Event::Started(self.number, end)));
    match ends.recv() {
      | Ok(()) | Err(_) => {},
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

struct EndScene {
  flaw: Flaw,
  kind: Kind,
  host: Host,
  runtime: Option<Runtime>,
  executor: TokioDispatcherExecutor,
  events: Receiver<Event>,
  reports: Sender<Event>,
  /// The running tasks, the oldest one first.
  running: VecDeque<Sender<()>>,
  submitted: usize,
  started: BTreeSet<usize>,
  refused: usize,
  dropped: usize,
  watch: Rc<RefCell<Watch>>,
}

impl EndScene {
  fn new(flaw: Flaw, kind: Kind, host: Host, watch: Rc<RefCell<Watch>>) -> Self {
    let runtime = if host == Host::RuntimeTasks { Kind::CurrentThread } else { kind }.runtime();
    let (reports, events) = channel();
    Self {
      flaw,
      kind,
      host,
      executor: Self::executor(flaw, host, runtime.handle()),
      runtime: Some(runtime),
      events,
      reports,
      running: VecDeque::new(),
      submitted: 0,
      started: BTreeSet::new(),
      refused: 0,
      dropped: 0,
      watch,
    }
  }

  fn executor(flaw: Flaw, host: Host, handle: &Handle) -> TokioDispatcherExecutor {
    let workers = WORKERS.try_into().expect("a number above zero");
    let runs = 1.try_into().expect("a number above zero");
    let threads = ThreadStarter::new(handle, "end", None, runs);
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
      | (Host::EnteredThreads, _) => TokioDispatcherExecutor::on_threads(threads, workers),
    }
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

  fn note(&mut self, event: Event) {
    match event {
      | Event::Started(number, end) => {
        assert!(self.started.insert(number), "task {number} runs a second time");
        self.running.push_back(end);
      },
      | Event::Dropped => self.dropped += 1,
    }
  }

  /// Waits until each worker rests, runs a task or has left.
  fn await_rest(&mut self) {
    let limit = Instant::now() + dilated(WAIT);
    while !self.is_at_rest() {
      assert!(Instant::now() < limit, "{}: the workers do not come to rest", self.watch.borrow().action);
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
    let served = queue.tasks.is_empty() || queue.running == queue.workers;
    queue.running == self.running.len() && queue.running + queue.resting == queue.workers && served
  }

  fn play(&mut self, action: &str, host: Option<Host>) {
    match action {
      | "start" | "startWithoutThreads" => {
        let host = host.unwrap_or(Host::RuntimeTasks);
        *self = Self::new(self.flaw, self.kind, host, Rc::clone(&self.watch));
      },
      | "submit" | "mutantWaitForLast" => self.submit(),
      | "finish" => drop(self.running.pop_front().expect("a task runs")),
      | "close" | "mutantCloseRetires" => self.close(),
      | "endRuntime" | "mutantEndUnheard" | "mutantEndDropsTasks" => drop(self.runtime.take()),
      | "rest" => {},
      | other => panic!("unexpected action {other}"),
    }
    self.await_rest();
  }
}

impl Drop for EndScene {
  fn drop(&mut self) {
    // A task ends once its sender is gone.
    self.running.clear();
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
    action.clone_into(&mut self.watch.borrow_mut().action);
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
      started: self.started.len(),
      refused: self.refused,
      dropped: self.dropped,
      watch: Some(Rc::clone(&self.watch)),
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

/// Replays walks of `step` from `init`, and names how the executor with `flaw` first leaves them.
fn replay(mode: ReplayMode, (init, step): (&str, &str), flaw: Flaw, kind: Kind) -> Result<(), String> {
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: None,
      init: Some(init.to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(40),
      max_steps: Some(12),
      seed: SEED.to_owned(),
    },
  };
  let watch = Rc::new(RefCell::new(Watch::default()));
  let scene = EndScene::new(flaw, kind, Host::RuntimeTasks, Rc::clone(&watch));
  let verdict = match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, scene),
    | ReplayMode::Live => run_test(scene, config),
  };
  outcome(step, verdict, &watch)
}

fn assert_follows(mode: ReplayMode) {
  for kind in [Kind::CurrentThread, Kind::OneWorker] {
    for step in ["step", "retirementStep"] {
      if let Err(divergence) = replay(mode, ("start", step), Flaw::None, kind) {
        panic!("the executor leaves its model: {divergence}");
      }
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
  let verdict = replay(ReplayMode::Cache, ("startWithoutThreads", "step"), Flaw::None, Kind::CurrentThread);
  assert_eq!(verdict, Ok(()));
}

/// The controls play cached walks only, because quint-connect plays new ones in any order.
fn assert_leaves<const N: usize>(cases: [(&str, Flaw, &str); N]) {
  for (step, flaw, divergence) in cases {
    for kind in [Kind::CurrentThread, Kind::OneWorker] {
      let verdict = replay(ReplayMode::Cache, ("start", step), flaw, kind);
      assert_eq!(verdict, Err(divergence.to_owned()), "{step}");
    }
  }
}

const BROKEN_EXECUTORS: [(&str, Flaw, &str); 3] = [
  ("step", Flaw::Unwatched, "endRuntime: workers: expected 1, got 2"),
  ("step", Flaw::WithoutRescue, "endRuntime: workers: expected 1, got 0"),
  ("step", Flaw::WatchEndsFirst, "close: retiring: expected 0, got 1"),
];

const BROKEN_MODELS: [(&str, Flaw, &str); 4] = [
  ("mutantStepWaitForLast", Flaw::None, "mutantWaitForLast: workers: expected 1, got 2"),
  ("mutantStepEndUnheard", Flaw::None, "mutantEndUnheard: retiring: expected 0, got 1"),
  ("mutantStepEndDropsTasks", Flaw::None, "mutantEndDropsTasks: workers: expected 0, got 1"),
  ("mutantStepCloseRetires", Flaw::None, "mutantCloseRetires: rescued: expected 1, got 0"),
];

#[test]
#[ignore = "cached quint-connect MBT negative control (runs via xtask replay-pool)"]
fn a_broken_end_of_a_tokio_dispatcher_leaves_the_model() {
  assert_leaves(BROKEN_EXECUTORS);
}

#[test]
#[ignore = "cached quint-connect MBT negative control (runs via xtask replay-pool)"]
fn the_end_of_a_tokio_dispatcher_leaves_broken_models() {
  assert_leaves(BROKEN_MODELS);
}

#[test]
fn broken_ends_of_a_tokio_dispatcher_leave_the_cached_walks() {
  assert_leaves(BROKEN_EXECUTORS);
  assert_leaves(BROKEN_MODELS);
}
