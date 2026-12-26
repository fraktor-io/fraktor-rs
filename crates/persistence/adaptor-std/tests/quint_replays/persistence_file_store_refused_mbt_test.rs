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

//! Replays `specs/interface/persistence_file_store_refused_contract.qnt` on a [`FileJournal`] whose tasks
//! go to the real dispatchers of an [`ActorSystem`], with executors that can refuse them (#3011).

use std::{
  env, fs,
  future::Future,
  io,
  num::NonZeroUsize,
  path::PathBuf,
  pin::Pin,
  process,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Condvar, Mutex, MutexGuard,
  },
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
};
use fraktor_actor_port::{
  executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable,
};
use fraktor_persistence_adaptor_std::storage::FileJournal;
use fraktor_persistence_kernel::extension::PersistenceDispatchers;
use fraktor_persistence_port::journal::{JournalPort, JournalRecord, JournalWriteBatch};
use fraktor_persistence_testkit::dilated;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{run_mbt, Walks};

const SPEC: &str = "specs/interface/persistence_file_store_refused_contract.qnt";
const SYSTEM: &str = "RefusedFileIo";

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
struct Threads {
  refusing: bool,
  plugin_busy: bool,
  /// Tasks that a dispatcher of persistence has taken and not ended.
  plugin_tasks: usize,
  replay_tasks: usize,
}

/// What the replay does to the executors of the persistence dispatchers.
#[derive(Default)]
struct Control {
  threads: Mutex<Threads>,
  changed: Condvar,
}

impl Control {
  fn change<T>(&self, change: impl FnOnce(&mut Threads) -> T) -> T {
    let changed = change(&mut self.threads.lock().expect("threads"));
    self.changed.notify_all();
    changed
  }

  fn wait_while(&self, holds: impl FnMut(&mut Threads) -> bool) -> MutexGuard<'_, Threads> {
    let threads = self.threads.lock().expect("threads");
    let limit = dilated(Duration::from_secs(20));
    let (threads, wait) = self.changed.wait_timeout_while(threads, limit, holds).expect("threads");
    assert!(!wait.timed_out(), "the dispatchers come to rest");
    threads
  }

  /// Waits until every task that can run has ended.
  fn rest(&self) {
    drop(self.wait_while(|threads| threads.replay_tasks > 0 || (threads.plugin_tasks > 0 && !threads.plugin_busy)));
  }
}

struct RefusingFactory {
  pools: ForkJoinExecutorFactory,
  control: Arc<Control>,
}

impl RefusingFactory {
  fn wrap(&self, name: &str, pool: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    let is_for = |id: &str| name.starts_with(&format!("{SYSTEM}-{id}"));
    let replays = is_for(PersistenceDispatchers::DEFAULT_REPLAY_DISPATCHER_ID);
    if replays || is_for(PersistenceDispatchers::DEFAULT_PLUGIN_DISPATCHER_ID) {
      Box::new(RefusingExecutor { pool, control: Arc::clone(&self.control), replays })
    } else {
      pool
    }
  }
}

impl DispatcherExecutorFactory for RefusingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.wrap(name, self.pools.create(name))
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.wrap(name, self.pools.create_with_settings(name, settings))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.wrap(name, self.pools.create_pinned(name))
  }
}

struct RefusingExecutor {
  pool: Box<dyn DispatcherExecutor>,
  control: Arc<Control>,
  replays: bool,
}

impl DispatcherExecutor for RefusingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    let replays = self.replays;
    let taken = self.control.change(|threads| {
      if !threads.refusing {
        *(if replays { &mut threads.replay_tasks } else { &mut threads.plugin_tasks }) += 1;
      }
      !threads.refusing
    });
    if !taken {
      return Err(RejectedExecution::new(task));
    }
    let control = Arc::clone(&self.control);
    self.pool.execute(Runnable::new(move || {
      if !replays {
        drop(control.wait_while(|threads| threads.plugin_busy));
      }
      task.run();
      control.change(|threads| *(if replays { &mut threads.replay_tasks } else { &mut threads.plugin_tasks }) -= 1);
    }))
  }

  fn shutdown(&self) {
    self.pool.shutdown();
  }
}

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).ok();
  }
}

/// Calls of one kind, each `true` when it succeeded.
#[derive(Default)]
struct Calls {
  open: Vec<Pin<Box<dyn Future<Output = bool>>>>,
  done: i64,
  failed: i64,
}

impl Calls {
  /// Takes the answers that are there.
  fn collect(&mut self) {
    let mut cx = Context::from_waker(Waker::noop());
    let (done, failed) = (&mut self.done, &mut self.failed);
    self.open.retain_mut(|call| match call.as_mut().poll(&mut cx) {
      | Poll::Pending => true,
      | Poll::Ready(succeeded) => {
        *(if succeeded { &mut *done } else { &mut *failed }) += 1;
        false
      },
    });
  }

  fn pending(&self) -> i64 {
    self.open.len() as i64
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RefusedState {
  refusing: bool,
  thread_busy: bool,
  pending_writes: i64,
  writes_done: i64,
  writes_failed: i64,
  pending_replays: i64,
  replays_done: i64,
  replays_failed: i64,
}

struct Scene {
  journal: Arc<FileJournal>,
  writes: Calls,
  replays: Calls,
  sequence_nr: u64,
  control: Arc<Control>,
  _system: ActorSystem,
  _dir: TempDir,
}

impl Scene {
  fn new() -> Self {
    let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
    let dir = TempDir(env::temp_dir().join(format!("fraktor-refused-mbt-{}-{id}", process::id())));
    let control = Arc::new(Control::default());
    let pools = ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads"));
    let factory = Arc::new(RefusingFactory { pools, control: Arc::clone(&control) });
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(PersistenceDispatchers::define_in(dispatchers));
    let system = ActorSystem::with_setup(SYSTEM, Arc::new(ChannelBoundary::new()), setup);
    let dispatcher = |id| system.dispatcher_execution_context(id).expect("a persistence dispatcher");
    let journal = FileJournal::open(
      &dir.0,
      dispatcher(PersistenceDispatchers::DEFAULT_PLUGIN_DISPATCHER_ID),
      dispatcher(PersistenceDispatchers::DEFAULT_REPLAY_DISPATCHER_ID),
    )
    .expect("open the journal");
    Self {
      journal: Arc::new(journal),
      writes: Calls::default(),
      replays: Calls::default(),
      sequence_nr: 0,
      control,
      _system: system,
      _dir: dir,
    }
  }

  fn write(&mut self) {
    self.sequence_nr += 1;
    let record = JournalRecord {
      persistence_id: "p1".into(),
      sequence_nr: self.sequence_nr,
      payload: vec![1],
      serializer_id: 1,
      manifest: "evt".into(),
      adapter_manifest: String::new(),
      writer_uuid: "w1".into(),
      timestamp_millis: 0,
      tags: Vec::new(),
      deleted: false,
    };
    let batch = JournalWriteBatch::new("p1".into(), vec![record]).expect("batch");
    let journal = Arc::clone(&self.journal);
    self.writes.open.push(Box::pin(async move { journal.write_messages(vec![batch]).await.is_ok() }));
  }

  fn replay(&mut self) {
    let journal = Arc::clone(&self.journal);
    self.replays.open.push(Box::pin(async move {
      journal.replay_messages("p1", 1, u64::MAX, u64::MAX, Box::new(|_| Ok(()))).await.is_ok()
    }));
  }

  /// Starts the new call, waits until the dispatchers rest, and takes the answers.
  fn settle(&mut self) {
    for calls in [&mut self.writes, &mut self.replays] {
      calls.collect();
    }
    self.control.rest();
    for calls in [&mut self.writes, &mut self.replays] {
      calls.collect();
    }
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    self.control.change(|threads| threads.plugin_busy = false);
  }
}

impl ReplayDriver for Scene {
  type State = RefusedState;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "init" => *self = Self::new(),
      | "refuseTasks" => self.control.change(|threads| threads.refusing = true),
      | "acceptTasks" => self.control.change(|threads| threads.refusing = false),
      | "occupyThread" => self.control.change(|threads| threads.plugin_busy = true),
      | "freeThread" | "freeThreadLost" => self.control.change(|threads| threads.plugin_busy = false),
      | "writeEvents" | "writeEventsLost" => self.write(),
      | "replayEvents" | "replayEventsLost" => self.replay(),
      | unknown => return Err(io::Error::other(format!("unexpected Quint action `{unknown}`")).into()),
    }
    self.settle();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let threads = self.control.threads.lock().expect("threads");
    Ok(RefusedState {
      refusing: threads.refusing,
      thread_busy: threads.plugin_busy,
      pending_writes: self.writes.pending(),
      writes_done: self.writes.done,
      writes_failed: self.writes.failed,
      pending_replays: self.replays.pending(),
      replays_done: self.replays.done,
      replays_failed: self.replays.failed,
    })
  }
}

impl State<Scene> for RefusedState {
  fn from_driver(driver: &Scene) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Scene {
  type State = RefusedState;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn walks(step: &str) -> Walks<'_> {
  Walks { step, count: 20, steps: 20 }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_file_store_refused_matches_quint_spec() {
  let states = run_mbt(SPEC, &walks("step"), Scene::new()).unwrap_or_else(|divergence| panic!("{divergence}"));
  assert!(states > 20, "replayed only {states} states");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_file_store_refused_rejects_mutants() {
  let lost_write = run_mbt(SPEC, &walks("lostWritesStep"), Scene::new()).expect_err("a write is lost");
  assert!(
    (lost_write.contains(" writeEventsLost.pendingWrites: expected 1, got 0"))
      || (lost_write.contains(" freeThreadLost.pendingWrites: expected ") && lost_write.ends_with(", got 0")),
    "{lost_write}"
  );
  let lost_replay = run_mbt(SPEC, &walks("lostReplaysStep"), Scene::new()).expect_err("a replay is lost");
  assert!(lost_replay.ends_with(" replayEventsLost.pendingReplays: expected 1, got 0"), "{lost_replay}");
}
