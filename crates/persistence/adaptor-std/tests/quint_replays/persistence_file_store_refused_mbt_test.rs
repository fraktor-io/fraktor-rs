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

//! Replays `specs/impl/persistence_file_store_refused_impl.qnt` on a [`FileJournal`] whose
//! replays go to the real replay dispatcher of an [`ActorSystem`], with an executor that can refuse them
//! and keep them waiting (#3011, #3062).

use std::{
  env, fs,
  future::Future,
  io,
  num::NonZeroUsize,
  path::PathBuf,
  pin::{pin, Pin},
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
  executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution,
  Runnable,
};
use fraktor_persistence_adaptor_std::storage::FileJournal;
use fraktor_persistence_kernel::extension::{PersistenceDispatchers, PersistenceSetup};
use fraktor_persistence_port::journal::{JournalPort, JournalRecord, JournalWriteBatch};
use fraktor_persistence_testkit::dilated;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{run_mbt, Walks};

const SPEC: &str = "specs/impl/persistence_file_store_refused_impl.qnt";
const SYSTEM: &str = "RefusedFileIo";

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
struct Threads {
  refusing: bool,
  busy: bool,
  /// Tasks that the dispatcher has taken and not ended.
  tasks: usize,
}

/// What the test does to the executor of the replay dispatcher.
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
    assert!(!wait.timed_out(), "the dispatcher comes to rest");
    threads
  }

  /// Waits until every task that can run has ended.
  fn rest(&self) {
    drop(self.wait_while(|threads| threads.tasks > 0 && !threads.busy));
  }
}

struct RefusingFactory {
  pools: ForkJoinExecutorFactory,
  control: Arc<Control>,
}

impl RefusingFactory {
  fn wrap(&self, name: &str, pool: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    if name.starts_with(&format!("{SYSTEM}-{}", PersistenceDispatchers::DEFAULT_REPLAY_DISPATCHER_ID)) {
      Box::new(RefusingExecutor { pool, control: Arc::clone(&self.control) })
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
}

impl DispatcherExecutor for RefusingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let taken = self.control.change(|threads| {
      threads.tasks += usize::from(!threads.refusing);
      !threads.refusing
    });
    if !taken {
      return Err(RejectedExecution::new(task).into());
    }
    let control = Arc::clone(&self.control);
    self.pool.execute(Runnable::new(move || {
      drop(control.wait_while(|threads| threads.busy));
      task.run();
      control.change(|threads| threads.tasks -= 1);
    }))
  }

  fn shutdown(&self) {
    self.pool.shutdown();
  }
}

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

/// Takes the answer of `call` if it is there.
fn answer(call: Pin<&mut (impl Future<Output = bool> + ?Sized)>) -> Option<bool> {
  match call.poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Pending => None,
    | Poll::Ready(succeeded) => Some(succeeded),
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RefusedState {
  refusing: bool,
  threads_busy: bool,
  pending_changes: i64,
  failed_changes: i64,
  writes_done: i64,
  deletes_done: i64,
  pending_replays: i64,
  failed_replays: i64,
  replays_done: i64,
}

struct Scene {
  journal: Arc<FileJournal>,
  open_replays: Vec<Pin<Box<dyn Future<Output = bool>>>>,
  answers: RefusedState,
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
      .with_setup(dispatchers)
      .with_setup(PersistenceSetup::new());
    let system = ActorSystem::with_setup(SYSTEM, Arc::new(ChannelBoundary::new()), setup);
    let replay_dispatcher = system
      .dispatcher_execution_context(PersistenceDispatchers::DEFAULT_REPLAY_DISPATCHER_ID)
      .expect("the replay dispatcher");
    let journal = FileJournal::open(&dir.0, replay_dispatcher).expect("open the journal");
    Self {
      journal: Arc::new(journal),
      open_replays: Vec::new(),
      answers: RefusedState::default(),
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
      adapter_manifest: Default::default(),
      writer_uuid: "w1".into(),
      timestamp_millis: 0,
      tags: Vec::new(),
      deleted: false,
    };
    let batch = JournalWriteBatch::new("p1".into(), vec![record]).expect("batch");
    let written = answer(pin!(async { self.journal.write_messages(vec![batch]).await.is_ok() }));
    self.change_ended(written, |answers| &mut answers.writes_done);
  }

  fn delete(&mut self) {
    let deleted = answer(pin!(async { self.journal.delete_messages_to("p1", self.sequence_nr).await.is_ok() }));
    self.change_ended(deleted, |answers| &mut answers.deletes_done);
  }

  /// Counts a write or a delete by the answer that it has when its call returns. Nothing polls it again, so
  /// one that a dispatcher runs stays without an answer.
  fn change_ended(&mut self, answer: Option<bool>, done: impl FnOnce(&mut RefusedState) -> &mut i64) {
    let answers = &mut self.answers;
    *match answer {
      | None => &mut answers.pending_changes,
      | Some(false) => &mut answers.failed_changes,
      | Some(true) => done(answers),
    } += 1;
  }

  fn replay(&mut self) {
    let journal = Arc::clone(&self.journal);
    self.open_replays.push(Box::pin(async move {
      journal.replay_messages("p1", 1, u64::MAX, u64::MAX, Box::new(|_| Ok(()))).await.is_ok()
    }));
  }

  fn collect_replays(&mut self) {
    let answers = &mut self.answers;
    self.open_replays.retain_mut(|call| {
      let answer = answer(call.as_mut());
      match answer {
        | None => {},
        | Some(false) => answers.failed_replays += 1,
        | Some(true) => answers.replays_done += 1,
      }
      answer.is_none()
    });
    answers.pending_replays = self.open_replays.len() as i64;
  }

  /// Starts the new replay, waits until the dispatcher rests, and takes the answers.
  fn settle(&mut self) {
    self.collect_replays();
    self.control.rest();
    self.collect_replays();
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    self.control.change(|threads| threads.busy = false);
  }
}

impl ReplayDriver for Scene {
  type State = RefusedState;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "init" => *self = Self::new(),
      | "refuseTasks" => self.control.change(|threads| threads.refusing = true),
      | "acceptTasks" => self.control.change(|threads| threads.refusing = false),
      | "occupyThreads" => self.control.change(|threads| threads.busy = true),
      | "freeThreads" => self.control.change(|threads| threads.busy = false),
      | "writeEvents" | "mutantHandsWriteOff" => self.write(),
      | "deleteEvents" | "mutantHandsDeleteOff" => self.delete(),
      | "replayEvents" | "mutantLosesReplay" => self.replay(),
      | unknown => return Err(io::Error::other(format!("unexpected Quint action `{unknown}`")).into()),
    }
    self.settle();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let threads = self.control.threads.lock().expect("threads");
    Ok(RefusedState { refusing: threads.refusing, threads_busy: threads.busy, ..self.answers.clone() })
  }

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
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

  fn config() -> Config {
    Config { state: &["state"], ..Config::default() }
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

/// Whether `divergence` is at `place`, the action and its field, and the journal counts one answer more there
/// than the broken model.
fn has_one_more(divergence: &str, place: &str) -> bool {
  let counts =
    divergence.split_once(&format!(" {place}: expected ")).and_then(|(_, counts)| counts.split_once(", got "));
  counts.is_some_and(|(model, journal)| {
    model.parse::<i64>().is_ok_and(|model| journal.parse::<i64>().is_ok_and(|journal| journal == model + 1))
  })
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_file_store_refused_rejects_mutants() {
  let handed_off = run_mbt(SPEC, &walks("mutantWriteStep"), Scene::new()).expect_err("a write is handed off");
  assert!(
    handed_off.ends_with(" mutantHandsWriteOff.failedChanges: expected 1, got 0")
      || handed_off.ends_with(" mutantHandsWriteOff.pendingChanges: expected 1, got 0"),
    "{handed_off}"
  );
  let handed_off = run_mbt(SPEC, &walks("mutantDeleteStep"), Scene::new()).expect_err("a delete is handed off");
  assert!(has_one_more(&handed_off, "mutantHandsDeleteOff.deletesDone"), "{handed_off}");
  let lost_replay = run_mbt(SPEC, &walks("mutantReplayStep"), Scene::new()).expect_err("a replay is lost");
  assert!(has_one_more(&lost_replay, "mutantLosesReplay.failedReplays"), "{lost_replay}");
}
