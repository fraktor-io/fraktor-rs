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
  config_of, outcome, suspend_resting, walks, Model, Phase, Watch, RUNS_PER_YIELD, WAIT, WAKE,
};
use crate::{
  dispatcher::{run_queue::RunQueue, tokio_dispatcher_executor::TokioDispatcherExecutor, worker::Worker},
  tests::dilated,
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
  /// Whether the runtime has ended, which drops other tasks than in the model.
  over: bool,
}

impl From<Model> for Load {
  fn from(model: Model) -> Self {
    let started = model.workers.values().filter(|worker| worker.phase == Phase::Running).count();
    let live = started + model.waiting;
    let running = live.min(WORKERS);
    Self {
      ended: model.seen.started - started,
      running,
      waiting: live - running,
      refused: model.seen.refused,
      closed: model.closed,
      watch: None,
      over: false,
    }
  }
}

impl PartialEq for Load {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.watch.is_none() { (self, other) } else { (other, self) };
    let fields = [
      ("ended", model.ended, real.ended),
      ("running", model.running, real.running),
      ("waiting", model.waiting, real.waiting),
      ("refused", model.refused, real.refused),
      ("closed", usize::from(model.closed), usize::from(real.closed)),
    ];
    let Some((field, model, real_value)) = fields.into_iter().find(|(_, model, real)| model != real) else {
      return true;
    };
    if real.over {
      return true;
    }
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
  events.send(Event::Started(commands)).ok();
  while let Ok(command) = received.recv() {
    match command {
      | Command::Submit => drop(events.send(Event::Submitted(submit(executor, events)))),
      | Command::End => return,
      | Command::Panic => resume_unwind(Box::new("the task panics")),
    }
  }
}

struct FreeScene {
  /// Whether a ring moves the worker to a queue that all threads take work from.
  steals: bool,
  runtime: Option<Runtime>,
  executor: Arc<TokioDispatcherExecutor>,
  events: Receiver<Event>,
  reports: Sender<Event>,
  /// The running tasks, the oldest one first.
  running: VecDeque<Sender<Command>>,
  taken: usize,
  ended: usize,
  refused: usize,
  over: bool,
  watch: Rc<RefCell<Watch>>,
}

impl FreeScene {
  fn new(steals: bool, watch: Rc<RefCell<Watch>>) -> Self {
    let runtime = Builder::new_multi_thread().worker_threads(WORKERS).build().expect("a runtime");
    let queue = Arc::new(RunQueue::new(WORKERS, steals.then(|| runtime.handle().clone())));
    for _ in 0..WORKERS {
      let runs = RUNS_PER_YIELD.try_into().expect("a number above zero");
      drop(runtime.spawn(Worker::new(Arc::clone(&queue), runs).work()));
    }
    let (reports, events) = channel();
    Self {
      steals,
      runtime: Some(runtime),
      executor: Arc::new(TokioDispatcherExecutor { queue, refusal: None }),
      events,
      reports,
      running: VecDeque::new(),
      taken: 0,
      ended: 0,
      refused: 0,
      over: false,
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
    if self.running.len() < WORKERS {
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
  fn await_rest(&self) {
    let limit = Instant::now() + dilated(WAIT);
    loop {
      let queue = self.executor.queue.lock();
      let (resting, closed) = (queue.resting, queue.closed);
      drop(queue);
      if closed {
        return;
      }
      if resting > 0 {
        return suspend_resting(self.runtime.as_ref().expect("the runtime has not ended"));
      }
      assert!(Instant::now() < limit, "the worker without a task does not rest");
      thread::sleep(dilated(Duration::from_micros(50)));
    }
  }

  fn end(&mut self, command: Command) {
    self.command(command);
    self.running.pop_front();
    self.ended += 1;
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
      | "init" => *self = Self::new(self.steals, Rc::clone(&self.watch)),
      | "submit" => {
        let taken = submit(&self.executor, &self.reports);
        self.count(taken);
      },
      | "submitInside" => self.submit_inside(),
      | "finish" => self.end(Command::End),
      | "panicIn" => self.end(Command::Panic),
      | "close" => self.executor.shutdown(),
      | "endRuntime" => self.over = true,
      | "look" | "settle" | "wake" | "goOn" => assert!(!self.over, "the model has no worker left for {action}"),
      | other => panic!("unexpected action {other}"),
    }
    self.settle();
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
    if action == "init" || !self.over {
      self.play(action);
    }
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
      over: self.over,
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
fn replay(mode: ReplayMode, step: &str, steals: bool) -> Result<(), String> {
  let watch = Rc::new(RefCell::new(Watch::default()));
  let (config, scene) = (config_of(step), FreeScene::new(steals, Rc::clone(&watch)));
  let verdict = match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, scene),
    | ReplayMode::Live => run_test(scene, config),
  };
  outcome(step, verdict, &watch)
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn free_tokio_workers_follow_their_model() {
  for step in ["step", "openStep"] {
    if let Err(divergence) = replay(walks(), step, true) {
      panic!("{step}: the executor leaves its model: {divergence}");
    }
  }
}

#[test]
#[ignore = "cached quint-connect MBT negative control (runs via xtask replay-pool)"]
fn free_tokio_workers_rung_into_a_slot_leave_the_model() {
  let verdict = replay(ReplayMode::Cache, "openStep", false);
  assert_eq!(verdict, Err("submitInside: running: expected 2, got 1".to_owned()));
}
