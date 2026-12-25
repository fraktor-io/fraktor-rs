// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! 1:1 `quint-connect` model-based tests replaying
//! `specs/impl/std_affinity_pool_impl.qnt` against a real 2-worker
//! `AffinityPoolExecutor` with bounded per-worker queues of capacity 2, plus
//! exact-divergence negative controls for all 5 broken modes (#2695).

use std::{
  cell::RefCell,
  collections::BTreeMap,
  env,
  num::NonZeroUsize,
  rc::Rc,
  result,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_adaptor_std::affinity_pool::{AffinityPoolConfig, AffinityPoolExecutor, QueueSelector};
use fraktor_actor_port::{DispatcherExecutor, Runnable};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

mod test_support;
use test_support::dilated;

const SPEC: &str = "specs/impl/std_affinity_pool_impl.qnt";
const MAIN: &str = "std_affinity_pool_impl";
const SEED: &str = "0x2695";
const SAMPLES: usize = 60;
const STEPS: usize = 12;
const SETTLE_LIMIT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PoolPhase {
  Running,
  ShuttingDown,
  Terminated,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObservedWorker {
  running: i64,
  queued: usize,
  renewed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  pool_phase: PoolPhase,
  workers: BTreeMap<i64, ObservedWorker>,
  completed: i64,
  rejected: i64,
}

#[derive(Deserialize)]
struct ModelWorker {
  running: i64,
  queue: Vec<i64>,
  renewed: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  pool_state: serde_json::Value,
  workers: BTreeMap<i64, ModelWorker>,
  completed: i64,
  rejected: i64,
}

impl From<ModelState> for Observed {
  fn from(model: ModelState) -> Self {
    let tag = model.pool_state.get("tag").and_then(|v| v.as_str()).unwrap_or("");
    let pool_phase = match tag {
      | "Running" => PoolPhase::Running,
      | "ShuttingDown" => PoolPhase::ShuttingDown,
      | "Terminated" | "ShutDown" => PoolPhase::Terminated,
      | other => panic!("unexpected PoolState tag: {other}"),
    };
    let workers = model
      .workers
      .into_iter()
      .map(|(k, w)| (k, ObservedWorker { running: w.running, queued: w.queue.len(), renewed: w.renewed }))
      .collect();
    Self { pool_phase, workers, completed: model.completed, rejected: model.rejected }
  }
}

/// Deterministic test selector reading the target slot from an atomic counter
/// set by the driver before each `execute` call.
struct KeyedSelector {
  next_slot: AtomicUsize,
}

impl QueueSelector for KeyedSelector {
  fn select_queue(&self, _task: &Runnable, queues: usize) -> usize {
    self.next_slot.load(Ordering::SeqCst) % queues
  }
}

enum Command {
  Finish,
  Panic,
}

struct RunningHandle {
  task_id: i64,
  cmd_tx: Sender<Command>,
}

struct Replay {
  pool: Option<AffinityPoolExecutor>,
  selector: Arc<KeyedSelector>,
  initial_threads: [Option<String>; 2],
  running: [Option<RunningHandle>; 2],
  queued: [usize; 2],
  renewed: [bool; 2],
  next_task: i64,
  completed: i64,
  rejected: i64,
  shutting_down: bool,
  started_rx: Receiver<(usize, i64, String, Sender<Command>)>,
  started_tx: Sender<(usize, i64, String, Sender<Command>)>,
  finished_rx: Receiver<usize>,
  finished_tx: Sender<usize>,
}

impl Replay {
  fn new() -> Self {
    let (started_tx, started_rx) = mpsc::channel();
    let (finished_tx, finished_rx) = mpsc::channel();
    Self {
      pool: None,
      selector: Arc::new(KeyedSelector { next_slot: AtomicUsize::new(0) }),
      initial_threads: [None, None],
      running: [None, None],
      queued: [0, 0],
      renewed: [false, false],
      next_task: 1,
      completed: 0,
      rejected: 0,
      shutting_down: false,
      started_rx,
      started_tx,
      finished_rx,
      finished_tx,
    }
  }

  fn reset(&mut self) {
    self.cleanup();
    let config = AffinityPoolConfig::new(NonZeroUsize::new(2).unwrap())
      .with_task_queue_size(NonZeroUsize::new(2).unwrap())
      .with_idle_cpu_level(1);
    let (started_tx, started_rx) = mpsc::channel();
    let (finished_tx, finished_rx) = mpsc::channel();
    self.started_tx = started_tx;
    self.started_rx = started_rx;
    self.finished_tx = finished_tx;
    self.finished_rx = finished_rx;
    self.initial_threads = [None, None];
    self.running = [None, None];
    self.queued = [0, 0];
    self.renewed = [false, false];
    self.next_task = 1;
    self.completed = 0;
    self.rejected = 0;
    self.shutting_down = false;
    self.pool = Some(AffinityPoolExecutor::with_queue_selector(
      "mbt-affinity",
      config,
      Arc::clone(&self.selector) as Arc<dyn QueueSelector>,
    ));
  }

  fn cleanup(&mut self) {
    for slot in &mut self.running {
      if let Some(handle) = slot.take() {
        let _ = handle.cmd_tx.send(Command::Finish);
      }
    }
    if let Some(pool) = self.pool.take() {
      pool.shutdown_now();
      let _ = pool.await_termination(dilated(SETTLE_LIMIT));
    }
  }

  fn wait_for_start(&mut self, expected_slot: usize) {
    let deadline = Instant::now() + dilated(SETTLE_LIMIT);
    while self.running[expected_slot].is_none() {
      let remaining = deadline.saturating_duration_since(Instant::now());
      assert!(!remaining.is_zero(), "timed out waiting for worker {expected_slot} to claim task");
      let (slot, task_id, thread_name, cmd_tx) = self.started_rx.recv_timeout(remaining).unwrap();
      self.queued[slot] = self.queued[slot].saturating_sub(1);
      if let Some(ref initial) = self.initial_threads[slot] {
        if initial != &thread_name {
          self.renewed[slot] = true;
        }
      } else {
        self.initial_threads[slot] = Some(thread_name);
      }
      self.running[slot] = Some(RunningHandle { task_id, cmd_tx });
    }
  }

  fn submit(&mut self, slot: usize) {
    let task_id = self.next_task;
    self.selector.next_slot.store(slot, Ordering::SeqCst);
    let started_tx = self.started_tx.clone();
    let finished_tx = self.finished_tx.clone();
    let was_idle = self.running[slot].is_none() && self.queued[slot] == 0;
    let pool = self.pool.as_ref().expect("pool initialized");
    let res = pool.execute(Runnable::new(move || {
      let (cmd_tx, cmd_rx) = mpsc::channel();
      let name = thread::current().name().unwrap_or("").to_owned();
      let _ = started_tx.send((slot, task_id, name, cmd_tx));
      match cmd_rx.recv() {
        | Ok(Command::Finish) | Err(_) => {
          let _ = finished_tx.send(slot);
        },
        | Ok(Command::Panic) => {
          panic!("mbt intentional panic on slot {slot}");
        },
      }
    }));
    match res {
      | Ok(()) => {
        self.next_task += 1;
        self.queued[slot] += 1;
        if was_idle {
          self.wait_for_start(slot);
        }
      },
      | Err(_) => {
        self.rejected += 1;
      },
    }
  }

  fn finish(&mut self, slot: usize) {
    let handle = self.running[slot].take().expect("worker must be running");
    handle.cmd_tx.send(Command::Finish).unwrap();
    let deadline = Instant::now() + dilated(SETTLE_LIMIT);
    loop {
      let remaining = deadline.saturating_duration_since(Instant::now());
      let finished_slot = self.finished_rx.recv_timeout(remaining).unwrap();
      if finished_slot == slot {
        break;
      }
    }
    self.completed += 1;
    if self.queued[slot] > 0 {
      self.wait_for_start(slot);
    }
    self.settle_termination();
  }

  fn panic_slot(&mut self, slot: usize) {
    let handle = self.running[slot].take().expect("worker must be running");
    handle.cmd_tx.send(Command::Panic).unwrap();
    self.renewed[slot] = true;
    if self.queued[slot] > 0 {
      self.wait_for_start(slot);
    }
    self.settle_termination();
  }

  fn shutdown(&mut self) {
    self.shutting_down = true;
    if let Some(pool) = self.pool.as_ref() {
      pool.shutdown();
    }
    self.settle_termination();
  }

  fn settle_termination(&mut self) {
    if self.shutting_down
      && self.running[0].is_none()
      && self.running[1].is_none()
      && self.queued[0] == 0
      && self.queued[1] == 0
    {
      if let Some(pool) = self.pool.as_ref() {
        assert!(pool.await_termination(dilated(SETTLE_LIMIT)), "pool failed to terminate after draining");
      }
    }
  }

  fn apply(&mut self, step: &Step) {
    match step.action_taken.as_str() {
      | "init"
      | "startAcceptAfterShutdown"
      | "startAcceptOverflow"
      | "startBreakAffinity"
      | "startDropOnShutdown"
      | "startAbandonOnPanic" => self.reset(),
      | "submit0" => self.submit(0),
      | "submit1" => self.submit(1),
      | "finish0" => self.finish(0),
      | "finish1" => self.finish(1),
      | "panic0" => self.panic_slot(0),
      | "panic1" => self.panic_slot(1),
      | "shutdown" => self.shutdown(),
      | other => panic!("unknown action: {other}"),
    }
  }

  fn observe(&self) -> Observed {
    let pool = self.pool.as_ref().expect("pool initialized");
    let pool_phase = if pool.is_terminated() {
      PoolPhase::Terminated
    } else if self.shutting_down {
      PoolPhase::ShuttingDown
    } else {
      PoolPhase::Running
    };
    let mut workers = BTreeMap::new();
    for slot in 0..2 {
      workers.insert(
        slot as i64,
        ObservedWorker {
          running: self.running[slot].as_ref().map_or(0, |h| h.task_id),
          queued: self.queued[slot],
          renewed: self.renewed[slot],
        },
      );
    }
    Observed { pool_phase, workers, completed: self.completed, rejected: self.rejected }
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    self.cleanup();
  }
}

#[derive(Clone, Debug)]
struct Divergence {
  step: usize,
  action: String,
  model: Observed,
  real: Observed,
}

#[derive(Debug, Default)]
struct Watch {
  step: usize,
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
}

impl Watch {
  fn enter(&mut self, action: &str) -> bool {
    if action == "init" || action.starts_with("start") {
      (self.step, self.diverged) = (0, false);
    } else {
      self.step += 1;
    }
    action.clone_into(&mut self.action);
    !self.diverged
  }

  fn compare(&mut self, model: &Observed, real: &Observed) {
    if self.diverged || model == real {
      return;
    }
    self.diverged = true;
    self.found.push(Divergence {
      step: self.step,
      action: self.action.clone(),
      model: model.clone(),
      real: real.clone(),
    });
  }
}

#[derive(Debug)]
struct Watched {
  state: Observed,
  watch: Option<Rc<RefCell<Watch>>>,
}

impl<'de> Deserialize<'de> for Watched {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Ok(Self { state: ModelState::deserialize(deserializer)?.into(), watch: None })
  }
}

impl PartialEq for Watched {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.watch.is_none() { (self, other) } else { (other, self) };
    let Some(watch) = &real.watch else { return model.state == real.state };
    watch.borrow_mut().compare(&model.state, &real.state);
    true
  }
}

struct AffinityDriver {
  replay: Replay,
  watch: Rc<RefCell<Watch>>,
}

impl State<AffinityDriver> for Watched {
  fn from_driver(driver: &AffinityDriver) -> Result<Self> {
    Ok(Self { state: driver.replay.observe(), watch: Some(Rc::clone(&driver.watch)) })
  }
}

impl Driver for AffinityDriver {
  type State = Watched;

  fn step(&mut self, step: &Step) -> Result {
    if self.watch.borrow_mut().enter(&step.action_taken) {
      self.replay.apply(step);
    }
    Ok(())
  }

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], ..DriverConfig::default() }
  }
}

fn replay(name: &str, init: &str) -> Vec<Divergence> {
  let seed = env::var("QUINT_SEED").ok().filter(|s| !s.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = AffinityDriver { replay: Replay::new(), watch: Rc::clone(&watch) };
  let config = Config {
    test_name: name.to_owned(),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(MAIN.to_owned()),
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  run_test(driver, config).unwrap_or_else(|error| panic!("{name} stopped the replay: {error:#}"));
  watch.take().found
}

#[test]
#[ignore = "requires Quint CLI; run via mbt-replays/std-affinity-pool.json"]
fn std_affinity_pool_matches_quint_spec() {
  let found = replay("affinity-pool-fixed", "init");
  assert!(found.is_empty(), "AffinityPoolExecutor diverged from spec: {found:#?}");
}

#[test]
#[ignore = "requires Quint CLI; run via mbt-replays/std-affinity-pool-mutants.json"]
fn std_affinity_pool_rejects_each_mutant() {
  let mutants = [
    ("accept-after-shutdown", "startAcceptAfterShutdown", &["submit0", "submit1"][..]),
    ("accept-overflow", "startAcceptOverflow", &["submit0", "submit1"][..]),
    ("break-affinity", "startBreakAffinity", &["submit0", "submit1"][..]),
    ("drop-on-shutdown", "startDropOnShutdown", &["shutdown"][..]),
    ("abandon-on-panic", "startAbandonOnPanic", &["panic0", "panic1"][..]),
  ];
  for (name, init_action, expected_actions) in mutants {
    let found = replay(name, init_action);
    assert!(!found.is_empty(), "mutant {name} unexpectedly matched AffinityPoolExecutor on every walk");
    for div in &found {
      assert!(
        expected_actions.contains(&div.action.as_str()),
        "mutant {name} diverged on unexpected action {} at step {} (expected one of {expected_actions:?}): model={:?}, real={:?}",
        div.action,
        div.step,
        div.model,
        div.real
      );
    }
  }
}
