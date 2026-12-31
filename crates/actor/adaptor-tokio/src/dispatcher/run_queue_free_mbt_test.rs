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

//! Replays `specs/impl/tokio_dispatcher_impl.qnt` on workers that run by themselves.
//!
//! The replay plays only what comes from outside the workers: submissions, the ends of the tasks,
//! and the end of the executor. [`Worker::work`] does the rest on a runtime with two threads. The
//! model leaves the steps of its workers open, and the real ones take theirs at once. So after each
//! action the replay compares what both have in common once the workers have nothing left to do: a
//! task waits only while each worker runs one.
//!
//! The walks of `sleeperStep` start on a runtime whose threads fall asleep as in #3321: one takes
//! both workers and blocks in the first, and the other one sleeps beside the second.

use std::{
  cell::RefCell,
  collections::VecDeque,
  panic::resume_unwind,
  path::Path,
  rc::Rc,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_port::{DispatcherExecutor, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;
use tokio::runtime::{Builder, Runtime};

use super::run_queue_mbt_test::{
  config_of, outcome, run_empty_task, walks, Model, Phase, Watch, RUNS_PER_YIELD, WAIT, WAKE,
};
use crate::{
  dispatcher::{
    lookout::Lookout, run_queue::RunQueue, tokio_dispatcher_executor::TokioDispatcherExecutor, worker::Worker,
  },
  tests::{dilated, Bedtime},
};

const WORKERS: usize = 2;

/// The tasks of an executor whose workers have nothing left to do.
#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Model")]
struct Load {
  ended: usize,
  running: usize,
  waiting: usize,
  refused: usize,
  closed: bool,
  watch: Option<Rc<RefCell<Watch>>>,
  /// Whether no thread has taken a worker yet.
  held: bool,
}

impl From<Model> for Load {
  fn from(model: Model) -> Self {
    let started = model.workers.values().filter(|worker| worker.phase == Phase::Running).count();
    let live = started + model.waiting;
    let lost = model.workers.values().filter(|worker| worker.phase == Phase::Stranded && !model.watched).count();
    let running = live.min(WORKERS - lost);
    Self {
      ended: model.seen.started - started,
      running,
      waiting: live - running,
      refused: model.seen.refused,
      closed: model.closed,
      watch: None,
      held: false,
    }
  }
}

impl PartialEq for Load {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.watch.is_none() { (self, other) } else { (other, self) };
    let running = if real.held { 0 } else { model.running };
    let fields = [
      ("ended", model.ended, real.ended),
      ("running", running, real.running),
      ("waiting", model.running + model.waiting - running, real.waiting),
      ("refused", model.refused, real.refused),
      ("closed", usize::from(model.closed), usize::from(real.closed)),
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

enum Command {
  Submit,
  End,
  Panic,
}

enum Event {
  /// A worker runs a task, which obeys the commands.
  Started(Sender<Command>),
  Submitted(bool),
}

fn submit(executor: &Arc<TokioDispatcherExecutor>, events: &Sender<Event>) -> bool {
  let (own, reports) = (Arc::clone(executor), events.clone());
  executor.execute(Runnable::new(move || obey(&own, &reports))).is_ok()
}

/// Runs until the replay ends the task.
fn obey(executor: &Arc<TokioDispatcherExecutor>, events: &Sender<Event>) {
  let (commands, received) = channel();
  drop(events.send(Event::Started(commands)));
  while let Ok(command) = received.recv() {
    match command {
      | Command::Submit => drop(events.send(Event::Submitted(submit(executor, events)))),
      | Command::End => return,
      | Command::Panic => resume_unwind(Box::new("the task panics")),
    }
  }
}

/// The runtime of a replay, and what is broken in the executor on it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Host {
  Awake,
  /// A ring leaves the worker in a slot that no other thread takes work from.
  AwakeWithSlot,
  /// Both threads are on their way to sleep when the executor starts.
  Sleepy,
  /// The same, and the executor has no lookout.
  SleepyWithoutLookout,
}

struct FreeScene {
  host: Host,
  runtime: Option<Runtime>,
  /// Lets the threads of a sleepy runtime go, the first one first.
  threads: Option<[Sender<()>; WORKERS]>,
  executor: Arc<TokioDispatcherExecutor>,
  events: Receiver<Event>,
  reports: Sender<Event>,
  /// The running tasks, the oldest one first.
  running: VecDeque<Sender<Command>>,
  taken: usize,
  ended: usize,
  refused: usize,
  watch: Rc<RefCell<Watch>>,
}

impl FreeScene {
  fn new(host: Host, watch: Rc<RefCell<Watch>>) -> Self {
    let (runtime, threads) = if matches!(host, Host::Sleepy | Host::SleepyWithoutLookout) {
      let (runtime, threads) = Bedtime::runtime();
      (runtime, Some(threads))
    } else {
      (Builder::new_multi_thread().worker_threads(WORKERS).build().expect("a runtime"), None)
    };
    let queue = Arc::new(RunQueue::new(WORKERS, (host != Host::AwakeWithSlot).then(|| runtime.handle().clone())));
    for _ in 0..WORKERS {
      let runs = RUNS_PER_YIELD.try_into().expect("a number above zero");
      drop(runtime.spawn(Worker::new(Arc::clone(&queue), runs).work()));
    }
    if host != Host::SleepyWithoutLookout {
      Lookout::start(&queue, runtime.handle());
    }
    let (reports, events) = channel();
    Self {
      host,
      runtime: Some(runtime),
      threads,
      executor: Arc::new(TokioDispatcherExecutor { queue, watch: None, refusal: None }),
      events,
      reports,
      running: VecDeque::new(),
      taken: 0,
      ended: 0,
      refused: 0,
      watch,
    }
  }

  fn count(&mut self, taken: bool) {
    self.taken += usize::from(taken);
    self.refused += usize::from(!taken);
  }

  fn command(&self, command: Command) {
    self.running.front().expect("a task runs").send(command).expect("the task obeys");
  }

  fn submit_inside(&mut self) {
    // On a sleepy runtime the other worker may be stranded, and never rest.
    if self.running.len() < WORKERS && self.host != Host::Sleepy {
      self.await_rest();
    }
    self.command(Command::Submit);
    loop {
      match self.events.recv_timeout(dilated(WAIT)).expect("the task answers") {
        | Event::Submitted(taken) => return self.count(taken),
        | Event::Started(commands) => self.running.push_back(commands),
      }
    }
  }

  /// Waits until the worker beside the one that runs a task is suspended, or gone.
  ///
  /// The queue may be empty, and then no lookout gets a stranded worker to a thread. The empty
  /// tasks do.
  fn await_rest(&self) {
    let runtime = self.runtime.as_ref().expect("the runtime has not ended");
    let limit = Instant::now() + dilated(WAIT);
    loop {
      let queue = self.executor.queue.lock();
      let (resting, closed) = (queue.resting, queue.closed);
      drop(queue);
      if closed {
        return;
      }
      if resting > 0 {
        return run_empty_task(runtime);
      }
      assert!(Instant::now() < limit, "the worker without a task does not rest");
      run_empty_task(runtime);
      thread::sleep(dilated(Duration::from_micros(50)));
    }
  }

  fn end(&mut self, command: Command) {
    self.command(command);
    self.running.pop_front();
    self.ended += 1;
  }

  /// Lets the first thread take both workers and block in a task. Then the other one falls asleep.
  fn fall_asleep(&mut self) {
    let Some([first, second]) = self.threads.take() else {
      return;
    };
    drop(first);
    let Event::Started(commands) = self.events.recv_timeout(dilated(WAIT)).expect("the first task starts") else {
      panic!("nobody told a task to submit");
    };
    self.running.push_back(commands);
    drop(second);
  }

  /// Waits for the tasks that free workers start, and takes note of any other one.
  fn settle(&mut self) {
    loop {
      let due = (self.taken - self.ended).min(WORKERS) > self.running.len();
      let limit = if due { dilated(WAKE) } else { Duration::ZERO };
      match self.events.recv_timeout(limit) {
        | Ok(Event::Started(commands)) => self.running.push_back(commands),
        | Ok(Event::Submitted(_)) => panic!("nobody told a task to submit"),
        | Err(_) => return,
      }
    }
  }

  fn play(&mut self, action: &str) {
    match action {
      | "start" => *self = Self::new(self.host, Rc::clone(&self.watch)),
      | "submit" | "mutantSubmitUnwatched" => {
        let taken = submit(&self.executor, &self.reports);
        self.count(taken);
      },
      | "submitInside" => self.submit_inside(),
      | "finish" => self.end(Command::End),
      | "panicIn" => self.end(Command::Panic),
      | "close" => self.executor.shutdown(),
      | "fallAsleep" => self.fall_asleep(),
      | "look" | "settle" | "wake" | "goOn" | "strand" | "rescue" | "doze" => {},
      | other => panic!("unexpected action {other}"),
    }
    if self.threads.is_none() {
      self.settle();
    }
  }
}

impl Drop for FreeScene {
  fn drop(&mut self) {
    // A task ends once nobody can command it.
    self.running.clear();
    self.executor.shutdown();
    if let Some(runtime) = self.runtime.take() {
      runtime.shutdown_background();
    }
  }
}

impl ReplayDriver for FreeScene {
  type State = Load;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    action.clone_into(&mut self.watch.borrow_mut().action);
    self.play(action);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let queue = self.executor.queue.lock();
    Ok(Load {
      ended: self.ended,
      running: self.running.len(),
      waiting: queue.tasks.len(),
      refused: self.refused,
      closed: queue.closed,
      watch: Some(Rc::clone(&self.watch)),
      held: self.threads.is_some(),
    })
  }
}

impl Driver for FreeScene {
  type State = Load;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<FreeScene> for Load {
  fn from_driver(scene: &FreeScene) -> QuintResult<Self> {
    scene.observe_state()
  }
}

/// Replays walks of `step`, and names how the executor first leaves them.
fn replay(mode: ReplayMode, step: &str, host: Host) -> Result<(), String> {
  let watch = Rc::new(RefCell::new(Watch::default()));
  let (config, scene) = (config_of(step), FreeScene::new(host, Rc::clone(&watch)));
  let verdict = match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, scene),
    | ReplayMode::Live => run_test(scene, config),
  };
  outcome(step, verdict, &watch)
}

fn assert_follows(mode: ReplayMode) {
  for (step, host) in [("step", Host::Awake), ("openStep", Host::Awake), ("sleeperStep", Host::Sleepy)] {
    if let Err(divergence) = replay(mode, step, host) {
      panic!("{step}: the executor leaves its model: {divergence}");
    }
  }
}

const RUNG_INTO_A_SLOT: (&str, Host, &str) =
  ("openStep", Host::AwakeWithSlot, "submitInside: running: expected 2, got 1");

/// #3321: the second worker is stranded, and nobody wakes a thread for the task that waits.
const WITHOUT_A_LOOKOUT: (&str, Host, &str) =
  ("sleeperStep", Host::SleepyWithoutLookout, "fallAsleep: running: expected 2, got 1");

const MODEL_WITHOUT_A_LOOKOUT: (&str, Host, &str) =
  ("submitUnwatchedStep", Host::Sleepy, "mutantSubmitUnwatched: running: expected 1, got 2");

fn assert_leaves((step, host, divergence): (&str, Host, &str)) {
  assert_eq!(replay(ReplayMode::Cache, step, host), Err(divergence.to_owned()), "{step}");
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn free_tokio_workers_follow_their_model() {
  assert_follows(walks());
}

#[test]
#[ignore = "cached quint-connect MBT negative control (runs via xtask replay-pool)"]
fn free_tokio_workers_rung_into_a_slot_leave_the_model() {
  assert_leaves(RUNG_INTO_A_SLOT);
}

#[test]
#[ignore = "cached quint-connect MBT negative control (runs via xtask replay-pool)"]
fn free_tokio_workers_without_a_lookout_leave_the_model() {
  assert_leaves(WITHOUT_A_LOOKOUT);
}

#[test]
#[ignore = "cached quint-connect MBT negative control (runs via xtask replay-pool)"]
fn free_tokio_workers_leave_a_model_without_a_lookout() {
  assert_leaves(MODEL_WITHOUT_A_LOOKOUT);
}

#[test]
fn free_tokio_workers_follow_their_cached_walks() {
  assert_follows(ReplayMode::Cache);
}

#[test]
fn broken_free_tokio_workers_leave_the_cached_walks() {
  [RUNG_INTO_A_SLOT, WITHOUT_A_LOOKOUT, MODEL_WITHOUT_A_LOOKOUT].into_iter().for_each(assert_leaves);
}

/// One thread has taken both workers along and blocks in the task of the first, and the other
/// thread sleeps. The queue is empty, so no lookout would help the second worker either.
#[test]
fn the_worker_without_a_task_comes_to_rest_when_the_last_thread_has_fallen_asleep() {
  let mut scene = FreeScene::new(Host::SleepyWithoutLookout, Rc::default());
  scene.play("submit");
  scene.play("fallAsleep");
  scene.await_rest();
  assert_eq!(scene.executor.queue.lock().resting, 1);
}
