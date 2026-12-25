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
//! `specs/impl/std_affinity_pool_impl.qnt` (`std_affinity_pool_replay`) against
//! a real 2-worker `AffinityPoolExecutor::new` (using the real
//! `FairDistributionHashCache` and `Runnable::with_affinity_key`) with bounded
//! per-worker queues of capacity 2, plus exact-divergence negative controls for
//! all 5 broken modes (#2695).

use std::{
  cell::RefCell,
  collections::BTreeMap,
  env,
  num::NonZeroUsize,
  panic,
  rc::Rc,
  result,
  sync::mpsc::{self, Receiver, Sender},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_adaptor_std::affinity_pool::{AffinityPoolConfig, AffinityPoolExecutor};
use fraktor_actor_port::{DispatcherExecutor, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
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
const AFFINITY_KEYS: [usize; 2] = [0x1001, 0x2002];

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
#[serde(rename_all = "camelCase")]
struct ModelWorker {
  running: i64,
  queued_len: usize,
  renewed: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  pool_state: serde_json::Value,
  w0: ModelWorker,
  w1: ModelWorker,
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
    let mut workers = BTreeMap::new();
    workers
      .insert(0, ObservedWorker { running: model.w0.running, queued: model.w0.queued_len, renewed: model.w0.renewed });
    workers
      .insert(1, ObservedWorker { running: model.w1.running, queued: model.w1.queued_len, renewed: model.w1.renewed });
    Self { pool_phase, workers, completed: model.completed, rejected: model.rejected }
  }
}

enum Command {
  Finish,
  Panic,
}

struct PanicSignal(Sender<usize>, usize);

impl Drop for PanicSignal {
  fn drop(&mut self) {
    let _ = self.0.send(self.1);
  }
}

struct RunningHandle {
  task_id: i64,
  cmd_tx: Sender<Command>,
}

struct Replay {
  pool: Option<AffinityPoolExecutor>,
  initial_threads: [Option<String>; 2],
  current_threads: [Option<String>; 2],
  running: [Option<RunningHandle>; 2],
  queued: [usize; 2],
  live: [bool; 2],
  renewed: [bool; 2],
  next_task: i64,
  completed: i64,
  rejected: i64,
  shutting_down: bool,
  last_exit_abrupt: bool,
  peer_exited_async_at_shutdown: bool,
  started_rx: Receiver<(usize, i64, String, Sender<Command>)>,
  started_tx: Sender<(usize, i64, String, Sender<Command>)>,
  finished_rx: Receiver<usize>,
  finished_tx: Sender<usize>,
  panicked_rx: Receiver<usize>,
  panicked_tx: Sender<usize>,
}

impl Replay {
  fn new() -> Self {
    let (started_tx, started_rx) = mpsc::channel();
    let (finished_tx, finished_rx) = mpsc::channel();
    let (panicked_tx, panicked_rx) = mpsc::channel();
    Self {
      pool: None,
      initial_threads: [None, None],
      current_threads: [None, None],
      running: [None, None],
      queued: [0, 0],
      live: [true, true],
      renewed: [false, false],
      next_task: 1,
      completed: 0,
      rejected: 0,
      shutting_down: false,
      last_exit_abrupt: false,
      peer_exited_async_at_shutdown: false,
      started_rx,
      started_tx,
      finished_rx,
      finished_tx,
      panicked_rx,
      panicked_tx,
    }
  }

  fn reset(&mut self) {
    self.cleanup();
    let config = AffinityPoolConfig::new(NonZeroUsize::new(1).unwrap().saturating_add(1))
      .with_task_queue_size(NonZeroUsize::new(1).unwrap())
      .with_idle_cpu_level(1);
    let (started_tx, started_rx) = mpsc::channel();
    let (finished_tx, finished_rx) = mpsc::channel();
    let (panicked_tx, panicked_rx) = mpsc::channel();
    self.started_tx = started_tx;
    self.started_rx = started_rx;
    self.finished_tx = finished_tx;
    self.finished_rx = finished_rx;
    self.panicked_tx = panicked_tx;
    self.panicked_rx = panicked_rx;
    self.initial_threads = [None, None];
    self.current_threads = [None, None];
    self.running = [None, None];
    self.queued = [0, 0];
    self.live = [true, true];
    self.renewed = [false, false];
    self.next_task = 1;
    self.completed = 0;
    self.rejected = 0;
    self.shutting_down = false;
    self.last_exit_abrupt = false;
    self.peer_exited_async_at_shutdown = false;
    self.pool = Some(AffinityPoolExecutor::new("mbt-affinity", config));
  }

  fn cleanup(&mut self) {
    let pool = self.pool.take();
    if let Some(ref pool) = pool {
      pool.shutdown_now();
    }
    for slot in &mut self.running {
      if let Some(handle) = slot.take() {
        let _ = handle.cmd_tx.send(Command::Finish);
      }
    }
    if let Some(pool) = pool {
      let _ = pool.await_termination(dilated(SETTLE_LIMIT));
    }
  }

  fn wait_for_start(&mut self, expected_key: usize) {
    let deadline = Instant::now() + dilated(SETTLE_LIMIT);
    while self.running[expected_key].is_none() {
      let remaining = deadline.saturating_duration_since(Instant::now());
      assert!(!remaining.is_zero(), "timed out waiting for worker {expected_key} to claim task");
      let (key, task_id, thread_name, cmd_tx) = self.started_rx.recv_timeout(remaining).unwrap();
      self.queued[key] = self.queued[key].saturating_sub(1);
      if let Some(ref initial) = self.initial_threads[key] {
        if initial != &thread_name {
          self.renewed[key] = true;
        }
      } else {
        // Verify that distinct affinity keys land on distinct worker threads.
        let other = 1 - key;
        if let Some(ref other_thread) = self.initial_threads[other] {
          assert_ne!(
            other_thread, &thread_name,
            "affinity keys 0 and 1 collided onto the same worker thread {thread_name}"
          );
        }
        self.initial_threads[key] = Some(thread_name.clone());
      }
      self.current_threads[key] = Some(thread_name);
      self.running[key] = Some(RunningHandle { task_id, cmd_tx });
    }
  }

  fn submit(&mut self, key: usize) {
    let task_id = self.next_task;
    let started_tx = self.started_tx.clone();
    let finished_tx = self.finished_tx.clone();
    let panicked_tx = self.panicked_tx.clone();
    let was_idle = self.live[key] && self.running[key].is_none() && self.queued[key] == 0;
    let pool = self.pool.as_ref().expect("pool initialized");
    let runnable = Runnable::new(move || {
      let (cmd_tx, cmd_rx) = mpsc::channel();
      let name = thread::current().name().unwrap_or("").to_owned();
      let _ = started_tx.send((key, task_id, name, cmd_tx));
      match cmd_rx.recv() {
        | Ok(Command::Finish) | Err(_) => {
          let _ = finished_tx.send(key);
        },
        | Ok(Command::Panic) => {
          panic::panic_any(PanicSignal(panicked_tx, key));
        },
      }
    })
    .with_affinity_key(AFFINITY_KEYS[key]);
    match pool.execute(runnable) {
      | Ok(()) => {
        self.next_task += 1;
        self.queued[key] += 1;
        if was_idle {
          self.wait_for_start(key);
        }
      },
      | Err(_) => {
        self.rejected += 1;
      },
    }
  }

  fn finish(&mut self, key: usize) {
    let handle = self.running[key].take().expect("worker must be running");
    handle.cmd_tx.send(Command::Finish).unwrap();
    let deadline = Instant::now() + dilated(SETTLE_LIMIT);
    loop {
      let remaining = deadline.saturating_duration_since(Instant::now());
      let finished_key = self.finished_rx.recv_timeout(remaining).unwrap();
      if finished_key == key {
        break;
      }
    }
    self.completed += 1;
    if self.queued[key] > 0 {
      self.wait_for_start(key);
    } else if self.shutting_down {
      self.live[key] = false;
      self.last_exit_abrupt = false;
      self.peer_exited_async_at_shutdown = true;
    }
    self.settle_termination();
  }

  fn panic_slot(&mut self, key: usize) {
    let handle = self.running[key].take().expect("worker must be running");
    handle.cmd_tx.send(Command::Panic).unwrap();
    // Wait until `handle_worker_panic` has finished and dropped the panic payload.
    let deadline = Instant::now() + dilated(SETTLE_LIMIT);
    loop {
      let remaining = deadline.saturating_duration_since(Instant::now());
      let panicked_key = self.panicked_rx.recv_timeout(remaining).unwrap();
      if panicked_key == key {
        break;
      }
    }
    if self.shutting_down {
      self.live[key] = false;
      self.last_exit_abrupt = true;
      return;
    }
    if self.queued[key] > 0 {
      self.wait_for_start(key);
    }
  }

  fn shutdown(&mut self) {
    self.shutting_down = true;
    if let Some(pool) = self.pool.as_ref() {
      pool.shutdown();
    }
    for key in 0..2 {
      if self.running[key].is_none() && self.queued[key] == 0 {
        self.live[key] = false;
        self.last_exit_abrupt = false;
        self.peer_exited_async_at_shutdown = true;
      }
    }
    self.settle_termination();
  }

  fn settle_termination(&mut self) {
    if self.shutting_down && !self.last_exit_abrupt && !self.live[0] && !self.live[1] {
      if let Some(pool) = self.pool.as_ref() {
        assert!(pool.await_termination(dilated(SETTLE_LIMIT)), "pool failed to terminate after workers exited");
      }
    }
  }

  fn apply(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "init"
      | "startAcceptAfterShutdown"
      | "startAcceptOverflow"
      | "startBreakAffinity"
      | "startDropOnShutdown"
      | "startAbandonOnPanic"
      | "startTerminateOnAbruptShutdown" => self.reset(),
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
    // When a peer exits normally asynchronously during shutdown (either unparked
    // while idle at `shutdown()`, or finishing its last task via `finish` before
    // `on_worker_exit` runs) and races with an abrupt panic on the other worker,
    // either `ShuttingDown` or `Terminated` is a permitted Pekko interleaving
    // (`AffinityPool.scala:194`).
    let pool_phase = if pool.is_terminated() && !(self.last_exit_abrupt && self.peer_exited_async_at_shutdown) {
      PoolPhase::Terminated
    } else if self.shutting_down {
      PoolPhase::ShuttingDown
    } else {
      PoolPhase::Running
    };
    let mut workers = BTreeMap::new();
    for key in 0..2 {
      workers.insert(
        key as i64,
        ObservedWorker {
          running: self.running[key].as_ref().map_or(0, |h| h.task_id),
          queued: self.queued[key],
          renewed: self.renewed[key],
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

impl ReplayDriver for AffinityDriver {
  type State = Watched;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if self.watch.borrow_mut().enter(step.action_taken()) {
      self.replay.apply(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Watched { state: self.replay.observe(), watch: Some(Rc::clone(&self.watch)) })
  }

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }
}

impl State<AffinityDriver> for Watched {
  fn from_driver(driver: &AffinityDriver) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for AffinityDriver {
  type State = Watched;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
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
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  };
  outcome.unwrap_or_else(|error| panic!("{name} stopped the replay: {error:#}"));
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
  type StateDiffCheck = fn(&Observed, &Observed) -> bool;
  let mutants: [(&str, &str, &[&str], StateDiffCheck); 6] = [
    ("accept-after-shutdown", "startAcceptAfterShutdown", &["submit0", "submit1"], |model, real| {
      model.rejected < real.rejected
    }),
    ("accept-overflow", "startAcceptOverflow", &["submit0", "submit1"], |model, real| model.rejected < real.rejected),
    ("break-affinity", "startBreakAffinity", &["submit0", "submit1"], |model, real| model.workers != real.workers),
    ("drop-on-shutdown", "startDropOnShutdown", &["shutdown"], |model, real| {
      let model_q: usize = model.workers.values().map(|w| w.queued).sum();
      let real_q: usize = real.workers.values().map(|w| w.queued).sum();
      model_q < real_q
    }),
    (
      "abandon-on-panic",
      "startAbandonOnPanic",
      &["panic0", "panic1", "submit0", "submit1", "shutdown"],
      |model, real| model.workers != real.workers || model.pool_phase != real.pool_phase,
    ),
    ("terminate-on-abrupt-shutdown", "startTerminateOnAbruptShutdown", &["panic0", "panic1"], |model, real| {
      model.pool_phase == PoolPhase::Terminated && real.pool_phase == PoolPhase::ShuttingDown
    }),
  ];
  for (name, init_action, expected_actions, check_diff) in mutants {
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
      assert!(
        check_diff(&div.model, &div.real),
        "mutant {name} diverged with unexpected state diff on {} at step {}: model={:?}, real={:?}",
        div.action,
        div.step,
        div.model,
        div.real
      );
    }
  }
}
