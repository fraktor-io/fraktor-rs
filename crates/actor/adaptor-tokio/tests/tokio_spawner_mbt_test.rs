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

//! Real-path `quint-connect` replay of `specs/boundary/tokio_spawner_boundary.qnt`
//! on a real multi-threaded Tokio runtime.

use core::fmt::{Debug, Formatter, Result as FmtResult};
use core::time::Duration;
use std::{cell::RefCell, collections::BTreeSet, env, io, rc::Rc, sync::mpsc, thread};

use fraktor_actor_adaptor_tokio::TokioSpawner;
use fraktor_actor_port::TaskSpawner;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver as ItfReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use tokio::{
  runtime::{Builder, Runtime},
  sync::oneshot,
  task::JoinHandle,
  time::timeout,
};

const SPEC: &str = "specs/boundary/tokio_spawner_boundary.qnt";
const MAIN: &str = "tokio_spawner_boundary";
const SEED: &str = "0x3605";
const STEP_TIMEOUT: Duration = Duration::from_secs(5);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum CallerBlock {
  Unknown,
  Disallowed,
  Allowed,
}

impl From<Option<bool>> for CallerBlock {
  fn from(value: Option<bool>) -> Self {
    match value {
      | None => Self::Unknown,
      | Some(false) => Self::Disallowed,
      | Some(true) => Self::Allowed,
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum SpawnTask {
  NotSpawned,
  Running,
  CompletedOk,
  CompletedPanic,
  Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum BlockingTask {
  NotBlocking,
  BlockingInFlight,
  BlockingDone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
  async_task: SpawnTask,
  blocking_task: BlockingTask,
  blocking_on_worker: bool,
  async_may_block: CallerBlock,
  blocking_may_block: CallerBlock,
}

impl Default for Snapshot {
  fn default() -> Self {
    Self {
      async_task: SpawnTask::NotSpawned,
      blocking_task: BlockingTask::NotBlocking,
      blocking_on_worker: false,
      async_may_block: CallerBlock::Unknown,
      blocking_may_block: CallerBlock::Unknown,
    }
  }
}

#[derive(Default)]
struct Trail {
  last_action: String,
  diverged: bool,
  divergences: BTreeSet<(String, &'static str)>,
}

struct Observed {
  snapshot: Snapshot,
  trail: Option<Rc<RefCell<Trail>>>,
}

impl<'de> Deserialize<'de> for Observed {
  fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
  where
    D: serde::Deserializer<'de>,
  {
    Snapshot::deserialize(deserializer).map(|snapshot| Self { snapshot, trail: None })
  }
}

impl PartialEq for Observed {
  fn eq(&self, other: &Self) -> bool {
    let (model, real, trail) = match (&self.trail, &other.trail) {
      | (Some(trail), None) => (&other.snapshot, &self.snapshot, trail),
      | (None, Some(trail)) => (&self.snapshot, &other.snapshot, trail),
      | _ => return self.snapshot == other.snapshot,
    };
    let mut trail = trail.borrow_mut();
    if trail.diverged {
      return true;
    }
    let field = if model.async_task != real.async_task {
      Some("asyncTask")
    } else if model.blocking_task != real.blocking_task {
      Some("blockingTask")
    } else if model.blocking_on_worker != real.blocking_on_worker {
      Some("blockingOnWorker")
    } else if model.async_may_block != real.async_may_block {
      Some("asyncMayBlock")
    } else if model.blocking_may_block != real.blocking_may_block {
      Some("blockingMayBlock")
    } else {
      None
    };
    if let Some(field) = field {
      let action = trail.last_action.clone();
      trail.divergences.insert((action, field));
      trail.diverged = true;
    }
    true
  }
}

impl Eq for Observed {}

impl Debug for Observed {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    self.snapshot.fmt(formatter)
  }
}

#[derive(Debug)]
enum AsyncCommand {
  FinishOk,
  Panic,
}

struct SpawnerDriver {
  runtime: Runtime,
  spawner: TokioSpawner,
  worker_tid: thread::ThreadId,
  async_cmd_tx: Option<oneshot::Sender<AsyncCommand>>,
  async_handle: Option<JoinHandle<usize>>,
  blocking_release_tx: Option<mpsc::Sender<()>>,
  blocking_handle: Option<JoinHandle<()>>,
  snapshot: Snapshot,
  trail: Rc<RefCell<Trail>>,
}

impl SpawnerDriver {
  fn new(trail: Rc<RefCell<Trail>>) -> Self {
    let runtime =
      Builder::new_multi_thread().worker_threads(1).enable_time().build().expect("multi-thread runtime builds");
    let worker_tid = runtime
      .block_on(async { runtime.spawn(async { thread::current().id() }).await })
      .expect("single worker thread id captured");
    let spawner = TokioSpawner::new(runtime.handle());
    Self {
      runtime,
      spawner,
      worker_tid,
      async_cmd_tx: None,
      async_handle: None,
      blocking_release_tx: None,
      blocking_handle: None,
      snapshot: Snapshot::default(),
      trail,
    }
  }

  fn cleanup(&mut self) {
    if let Some(handle) = self.async_handle.take() {
      handle.abort();
      let _ = self.runtime.block_on(async { timeout(dilated(STEP_TIMEOUT), handle).await });
    }
    self.async_cmd_tx = None;
    if let Some(tx) = self.blocking_release_tx.take() {
      let _ = tx.send(());
    }
    if let Some(handle) = self.blocking_handle.take() {
      let _ = self.runtime.block_on(async { timeout(dilated(STEP_TIMEOUT), handle).await });
    }
  }

  fn reset(&mut self) {
    self.cleanup();
    self.snapshot = Snapshot::default();
  }
}

impl Drop for SpawnerDriver {
  fn drop(&mut self) {
    self.cleanup();
  }
}

impl ItfReplayDriver for SpawnerDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    {
      let mut trail = self.trail.borrow_mut();
      if action == "init" {
        trail.diverged = false;
      } else if trail.diverged {
        return Ok(());
      }
      trail.last_action = String::from(action);
    }
    match action {
      | "init" => self.reset(),
      | "spawnAsync" | "mutantAsyncMayBlock" => {
        let (cmd_tx, cmd_rx) = oneshot::channel();
        let (started_tx, started_rx) = oneshot::channel();
        let spawner = self.spawner.clone();
        let (may_block, handle) = self.runtime.block_on(async {
          let handle = spawner.spawn(async move {
            let may_block = CallerBlock::from(TokioSpawner::caller_may_block());
            let _ = started_tx.send(may_block);
            match cmd_rx.await {
              | Ok(AsyncCommand::FinishOk) => 42,
              | Ok(AsyncCommand::Panic) => panic!("scripted async panic"),
              | Err(_) => 0,
            }
          });
          let may_block =
            timeout(dilated(STEP_TIMEOUT), started_rx).await.expect("async task starts").expect("started channel");
          (may_block, handle)
        });
        self.async_cmd_tx = Some(cmd_tx);
        self.async_handle = Some(handle);
        self.snapshot.async_task = SpawnTask::Running;
        self.snapshot.async_may_block = may_block;
      },
      | "completeAsyncOk" => {
        self
          .async_cmd_tx
          .take()
          .expect("async cmd channel")
          .send(AsyncCommand::FinishOk)
          .expect("the async task waits for its command");
        let handle = self.async_handle.take().expect("async handle");
        let value = self
          .runtime
          .block_on(async { timeout(dilated(STEP_TIMEOUT), handle).await })
          .expect("async task completes")
          .expect("async task succeeds");
        assert_eq!(value, 42);
        self.snapshot.async_task = SpawnTask::CompletedOk;
      },
      | "panicAsync" => {
        self
          .async_cmd_tx
          .take()
          .expect("async cmd channel")
          .send(AsyncCommand::Panic)
          .expect("the async task waits for its command");
        let handle = self.async_handle.take().expect("async handle");
        let err = self
          .runtime
          .block_on(async { timeout(dilated(STEP_TIMEOUT), handle).await })
          .expect("async task completes")
          .expect_err("async task panics");
        assert!(err.is_panic());
        self.snapshot.async_task = SpawnTask::CompletedPanic;
      },
      | "cancelAsync" => {
        let handle = self.async_handle.take().expect("async handle");
        handle.abort();
        let err = self
          .runtime
          .block_on(async { timeout(dilated(STEP_TIMEOUT), handle).await })
          .expect("cancelled task finishes")
          .expect_err("cancelled task returns JoinError");
        assert!(err.is_cancelled());
        self.snapshot.async_task = SpawnTask::Cancelled;
      },
      | "spawnBlocking" | "mutantBlockingOnWorker" | "mutantBlockingDisallowed" => {
        let spawner = self.spawner.clone();
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (blocking_tid, may_block, handle) = self.runtime.block_on(async {
          let spawner_inner = spawner.clone();
          let (spawner_tid, handle) = spawner
            .spawn(async move {
              let spawner_tid = thread::current().id();
              let handle = spawner_inner.spawn_blocking(move || {
                let blocking_tid = thread::current().id();
                let may_block = CallerBlock::from(TokioSpawner::caller_may_block());
                let _ = entered_tx.send((blocking_tid, may_block));
                let _ = release_rx.recv_timeout(dilated(STEP_TIMEOUT));
              });
              (spawner_tid, handle)
            })
            .await
            .expect("worker spawns blocking task");
          assert_eq!(spawner_tid, self.worker_tid, "single-worker runtime runs async tasks on its worker");
          let (blocking_tid, may_block) =
            timeout(dilated(STEP_TIMEOUT), entered_rx).await.expect("blocking task starts").expect("blocking channel");
          (blocking_tid, may_block, handle)
        });
        self.blocking_release_tx = Some(release_tx);
        self.blocking_handle = Some(handle);
        self.snapshot.blocking_task = BlockingTask::BlockingInFlight;
        self.snapshot.blocking_on_worker = blocking_tid == self.worker_tid;
        self.snapshot.blocking_may_block = may_block;
      },
      | "completeBlocking" => {
        match self.blocking_release_tx.take().expect("blocking release").send(()) {
          | Ok(()) | Err(_) => {},
        }
        let handle = self.blocking_handle.take().expect("blocking handle");
        self
          .runtime
          .block_on(async { timeout(dilated(STEP_TIMEOUT), handle).await })
          .expect("blocking task finishes")
          .expect("blocking task succeeds");
        self.snapshot.blocking_task = BlockingTask::BlockingDone;
        self.snapshot.blocking_on_worker = false;
      },
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SpawnerDriver {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl State<SpawnerDriver> for Observed {
  fn from_driver(driver: &SpawnerDriver) -> QuintResult<Self> {
    Ok(Self { snapshot: driver.snapshot, trail: Some(Rc::clone(&driver.trail)) })
  }
}

fn replay(mode: ReplayMode, step: &str, max_samples: usize, max_steps: usize) -> BTreeSet<(String, &'static str)> {
  let trail = Rc::new(RefCell::new(Trail::default()));
  let driver = SpawnerDriver::new(Rc::clone(&trail));
  let config = Config {
    test_name: format!("tokio_spawner {step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(String::from(MAIN)),
      init: Some(String::from("init")),
      step: Some(String::from(step)),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: String::from(SEED),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("{step} replay failed: {error:#}"));
  Rc::into_inner(trail).expect("replay finished").into_inner().divergences
}

fn run_positive(mode: ReplayMode) {
  let divergences = replay(mode, "step", 40, 6);
  assert!(divergences.is_empty(), "TokioSpawner diverged from model: {divergences:?}");
}

fn run_mutants(mode: ReplayMode) {
  let mutants = [
    ("BlockingOnWorker", "mutantBlockingOnWorker", "blockingOnWorker"),
    ("BlockingDisallowed", "mutantBlockingDisallowed", "blockingMayBlock"),
    ("AsyncMayBlock", "mutantAsyncMayBlock", "asyncMayBlock"),
  ];
  for (suffix, action, field) in mutants {
    let divergences = replay(mode, &format!("mutantStep{suffix}"), 40, 6);
    assert_eq!(
      divergences,
      BTreeSet::from([(String::from(action), field)]),
      "mutantStep{suffix} must diverge specifically at ({action}, {field})"
    );
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tokio_spawner_matches_quint_spec() {
  run_positive(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tokio_spawner_rejects_control_mutants() {
  run_mutants(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn tokio_spawner_matches_cached_walks() {
  run_positive(ReplayMode::Cache);
}

#[test]
fn tokio_spawner_rejects_cached_mutants() {
  run_mutants(ReplayMode::Cache);
}
