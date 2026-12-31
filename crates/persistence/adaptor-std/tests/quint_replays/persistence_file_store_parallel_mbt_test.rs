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

//! External public-API `quint-connect` MBT replay of
//! `specs/interface/persistence_file_store_parallel_contract.qnt` over real `FileJournal` and
//! `LocalSnapshotStore` (#2479), with named-divergence negative controls for single-worker
//! regressions.

use fraktor_actor_port::ExecutionFailure;
use std::{
  cell::RefCell,
  env, fmt, fs, io,
  num::NonZeroUsize,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    mpsc::{self, Receiver, RecvTimeoutError, Sender},
    Arc, Mutex,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_persistence_adaptor_std::storage::{FileJournal, LocalSnapshotStore};
use fraktor_persistence_kernel::replay::collect_replay;
use fraktor_persistence_port::{
  journal::{JournalPort, JournalRecord, JournalWriteBatch},
  snapshot::{SnapshotRecord, SnapshotSelection, SnapshotStorePort},
};
use fraktor_persistence_tck::{drive_port_future, file_dispatcher};
use fraktor_persistence_testkit::dilated;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "specs/interface/persistence_file_store_parallel_contract.qnt";
const SEED: &str = "0x2479";
const SAMPLES: usize = 30;
const STEPS: usize = 10;

static NEXT_MBT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let id = NEXT_MBT_DIR.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-parallel-mbt-{prefix}-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

fn journal_record(pid: &str, seq: u64) -> JournalRecord {
  JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    payload: vec![seq as u8],
    serializer_id: 1,
    manifest: "evt".into(),
    adapter_manifest: Default::default(),
    writer_uuid: "w-1".into(),
    timestamp_millis: seq * 10,
    tags: Vec::new(),
    deleted: false,
  }
}

fn snapshot_record(pid: &str, seq: u64) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    timestamp_millis: seq * 10,
    payload: vec![seq as u8],
    serializer_id: 1,
    manifest: "snap".into(),
  }
}

fn corrupt_newest_snapshot(dir: &Path) {
  let mut snap_files: Vec<PathBuf> = fs::read_dir(dir)
    .expect("read snapshot dir")
    .filter_map(|e| e.ok().map(|entry| entry.path()))
    .filter(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.ends_with(".snap")))
    .collect();
  snap_files.sort();
  let newest = snap_files.pop().expect("pid-a newest snapshot file");
  fs::write(newest, b"corrupt-snapshot-bytes").expect("corrupt snapshot file");
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ParallelStoreState {
  journal_read_blocked: bool,
  journal_reads_completed: i64,
  journal_concurrent_ops_completed: i64,
  journal_blocked_ops: i64,
  snapshot_call_blocked: bool,
  snapshot_calls_completed: i64,
  snapshot_concurrent_calls_completed: i64,
  snapshot_blocked_calls: i64,
}

type BarrierPair = (Sender<()>, Receiver<()>);

/// How long a call may take before the replay counts it as blocked. A call that overlaps the held one
/// always completes, however slow the disk is, so only a real fault waits this long (#3223).
const CALL_LIMIT: Duration = Duration::from_secs(30);

/// A store call that stays inside the store until it is released. It has no time limit while it is held,
/// because the replay decides how long that is.
struct HeldCall {
  release: Sender<()>,
  done: Receiver<()>,
  thread: JoinHandle<()>,
}

impl HeldCall {
  /// Runs `call` on a thread of its own, and returns once it sends on the sender that it is given.
  fn start(call: impl FnOnce(BarrierPair) + Send + 'static) -> Self {
    let (started_tx, started) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let (done_tx, done) = mpsc::channel();
    let thread = thread::spawn(move || {
      call((started_tx, release_rx));
      match done_tx.send(()) {
        | Ok(()) | Err(_) => {},
      }
    });
    started.recv_timeout(dilated(CALL_LIMIT)).expect("the call is held inside the store");
    Self { release, done, thread }
  }

  /// Releases the call and returns how it ended, or `None` when it did not end within the limit.
  fn end(self) -> Option<thread::Result<()>> {
    self.release.send(()).expect("the held call waits for this");
    match self.done.recv_timeout(dilated(CALL_LIMIT)) {
      | Err(RecvTimeoutError::Timeout) => None,
      | _ => Some(self.thread.join()),
    }
  }

  fn finish(self) {
    self.end().expect("the released call completes").expect("the held call");
  }
}

struct ParallelStoreMbt {
  _dir: TempDir,
  journal: Arc<FileJournal>,
  snapshots: Arc<LocalSnapshotStore>,
  snap_hook_gate: Arc<Mutex<Option<BarrierPair>>>,
  held_journal_read: Option<HeldCall>,
  journal_reads_completed: i64,
  journal_concurrent_ops_completed: i64,
  journal_blocked_ops: i64,
  journal_seq_b: u64,
  held_snapshot_call: Option<HeldCall>,
  snapshot_calls_completed: i64,
  snapshot_concurrent_calls_completed: i64,
  snapshot_blocked_calls: i64,
  snapshot_seq_c: u64,
  call_limit: Duration,
}

impl Drop for ParallelStoreMbt {
  fn drop(&mut self) {
    self.held_journal_read.take().and_then(HeldCall::end);
    self.held_snapshot_call.take().and_then(HeldCall::end);
  }
}

impl ParallelStoreMbt {
  fn new() -> Self {
    Self::on(file_dispatcher(), file_dispatcher(), dilated(CALL_LIMIT))
  }

  fn on(
    replay_dispatcher: Arc<dyn TaskExecutor>,
    stream_dispatcher: Arc<dyn TaskExecutor>,
    call_limit: Duration,
  ) -> Self {
    let dir = TempDir::new("store");
    let j_dir = dir.path().join("journal");
    let s_dir = dir.path().join("snapshots");
    let journal = Arc::new(FileJournal::open(&j_dir, replay_dispatcher).expect("open FileJournal"));
    let snap_hook_gate: Arc<Mutex<Option<BarrierPair>>> = Arc::new(Mutex::new(None));
    let hook_gate = Arc::clone(&snap_hook_gate);
    let attempts = NonZeroUsize::new(2).expect("positive");
    let snapshots = Arc::new(
      LocalSnapshotStore::open_with(&s_dir, stream_dispatcher, attempts, move |_| {
        if let Some((started_tx, release_rx)) = hook_gate.lock().expect("hook gate").take() {
          match started_tx.send(()) {
            | Ok(()) | Err(_) => {},
          }
          match release_rx.recv() {
            | Ok(()) | Err(_) => {},
          }
        }
      })
      .expect("open LocalSnapshotStore"),
    );

    let timeout = dilated(CALL_LIMIT);
    let seed_a = JournalWriteBatch::new("pid-a".into(), vec![journal_record("pid-a", 1)]).expect("batch a");
    let seed_b = JournalWriteBatch::new("pid-b".into(), vec![journal_record("pid-b", 1)]).expect("batch b");
    drive_port_future(journal.write_messages(vec![seed_a, seed_b]), timeout).expect("driver").expect("seed journal");

    drive_port_future(snapshots.save_snapshot(snapshot_record("pid-a", 1)), timeout)
      .expect("driver")
      .expect("seed snap a1");
    drive_port_future(snapshots.save_snapshot(snapshot_record("pid-a", 2)), timeout)
      .expect("driver")
      .expect("seed snap a2");
    corrupt_newest_snapshot(&s_dir);
    drive_port_future(snapshots.save_snapshot(snapshot_record("pid-b", 1)), timeout)
      .expect("driver")
      .expect("seed snap b1");

    Self {
      _dir: dir,
      journal,
      snapshots,
      snap_hook_gate,
      held_journal_read: None,
      journal_reads_completed: 0,
      journal_concurrent_ops_completed: 0,
      journal_blocked_ops: 0,
      journal_seq_b: 1,
      held_snapshot_call: None,
      snapshot_calls_completed: 0,
      snapshot_concurrent_calls_completed: 0,
      snapshot_blocked_calls: 0,
      snapshot_seq_c: 1,
      call_limit,
    }
  }

  fn reset(&mut self) {
    *self = Self::new();
  }

  fn snapshot(&self) -> ParallelStoreState {
    ParallelStoreState {
      journal_read_blocked: self.held_journal_read.is_some(),
      journal_reads_completed: self.journal_reads_completed,
      journal_concurrent_ops_completed: self.journal_concurrent_ops_completed,
      journal_blocked_ops: self.journal_blocked_ops,
      snapshot_call_blocked: self.held_snapshot_call.is_some(),
      snapshot_calls_completed: self.snapshot_calls_completed,
      snapshot_concurrent_calls_completed: self.snapshot_concurrent_calls_completed,
      snapshot_blocked_calls: self.snapshot_blocked_calls,
    }
  }

  fn do_block_journal_read(&mut self) {
    let journal = Arc::clone(&self.journal);
    self.held_journal_read = Some(HeldCall::start(move |held| {
      let held = Mutex::new(Some(held));
      let replay = journal.replay_messages(
        "pid-a",
        1,
        u64::MAX,
        u64::MAX,
        Box::new(move |_| {
          if let Some((started, release)) = held.lock().expect("lock").take() {
            match started.send(()) {
              | Ok(()) | Err(_) => {},
            }
            match release.recv() {
              | Ok(()) | Err(_) => {},
            }
          }
          Ok(())
        }),
      );
      drive_port_future(replay, Duration::MAX).expect("no time limit").expect("replay pid-a");
    }));
  }

  fn do_journal_op_while_read_blocked(&mut self) {
    self.journal_seq_b += 1;
    if self.journal_op_completes(self.journal_seq_b).is_some() {
      self.journal_concurrent_ops_completed += 1;
    } else {
      self.journal_blocked_ops += 1;
    }
  }

  /// Returns `None` when a call does not complete while the replay of `pid-a` is held.
  ///
  /// # Panics
  ///
  /// Panics when a call completes with a wrong answer, which is a fault of another kind.
  fn journal_op_completes(&self, next_seq: u64) -> Option<()> {
    let batch = JournalWriteBatch::new("pid-b".into(), vec![journal_record("pid-b", next_seq)]).expect("batch");
    let written = drive_port_future(self.journal.write_messages(vec![batch]), self.call_limit)?;
    assert_eq!(written, Ok(vec![Ok(())]), "write pid-b {next_seq}");
    let highest = drive_port_future(self.journal.read_highest_sequence_nr("pid-b", 0), self.call_limit)?;
    assert_eq!(highest, Ok(next_seq), "highest sequence number of pid-b");
    let replay = collect_replay(self.journal.as_ref(), "pid-b", 1, u64::MAX, u64::MAX);
    let events = drive_port_future(replay, self.call_limit)?.expect("replay pid-b");
    let replayed: Vec<u64> = events.iter().map(|event| event.sequence_nr).collect();
    assert_eq!(replayed, [next_seq - 1, next_seq], "events of pid-b");
    let deleted = drive_port_future(self.journal.delete_messages_to("pid-b", next_seq - 1), self.call_limit)?;
    assert_eq!(deleted, Ok(()), "delete pid-b to {}", next_seq - 1);
    Some(())
  }

  fn do_unblock_journal_read(&mut self) {
    self.held_journal_read.take().expect("blocked journal read").finish();
    self.journal_reads_completed += 1;
  }

  fn do_block_snapshot_call(&mut self) {
    let gate = Arc::clone(&self.snap_hook_gate);
    let snapshots = Arc::clone(&self.snapshots);
    self.held_snapshot_call = Some(HeldCall::start(move |held| {
      *gate.lock().expect("hook gate") = Some(held);
      let load = snapshots.load_snapshot("pid-a", SnapshotSelection::latest());
      let loaded =
        drive_port_future(load, Duration::MAX).expect("no time limit").expect("load pid-a").expect("fallback snapshot");
      assert_eq!(loaded.sequence_nr, 1);
    }));
  }

  fn do_snapshot_op_while_call_blocked(&mut self) {
    let seq = self.snapshot_seq_c;
    self.snapshot_seq_c += 1;
    if self.snapshot_op_completes(seq).is_some() {
      self.snapshot_concurrent_calls_completed += 1;
    } else {
      self.snapshot_blocked_calls += 1;
    }
  }

  /// Returns `None` when a call does not complete while the load of `pid-a` is held.
  ///
  /// # Panics
  ///
  /// Panics when a call completes with a wrong answer, which is a fault of another kind.
  fn snapshot_op_completes(&self, seq: u64) -> Option<()> {
    let load = self.snapshots.load_snapshot("pid-b", SnapshotSelection::latest());
    let loaded = drive_port_future(load, self.call_limit)?;
    assert_eq!(loaded, Ok(Some(snapshot_record("pid-b", 1))), "load pid-b");
    let saved = drive_port_future(self.snapshots.save_snapshot(snapshot_record("pid-c", seq)), self.call_limit)?;
    assert_eq!(saved, Ok(()), "save pid-c {seq}");
    let deleted = drive_port_future(self.snapshots.delete_snapshot("pid-c", seq, None), self.call_limit)?;
    assert_eq!(deleted, Ok(()), "delete pid-c {seq}");
    Some(())
  }

  fn do_unblock_snapshot_call(&mut self) {
    self.held_snapshot_call.take().expect("blocked snapshot call").finish();
    self.snapshot_calls_completed += 1;
  }
}

impl ReplayDriver for ParallelStoreMbt {
  type State = ParallelStoreState;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "init" | "initSingleWorkerJournal" | "initSingleWorkerSnapshot" => self.reset(),
      | "blockJournalRead" => self.do_block_journal_read(),
      | "journalOpWhileReadBlocked" => self.do_journal_op_while_read_blocked(),
      | "unblockJournalRead" => self.do_unblock_journal_read(),
      | "blockSnapshotCall" => self.do_block_snapshot_call(),
      | "snapshotOpWhileCallBlocked" => self.do_snapshot_op_while_call_blocked(),
      | "unblockSnapshotCall" => self.do_unblock_snapshot_call(),
      | unknown => return Err(io::Error::other(format!("unexpected Quint action `{unknown}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.snapshot())
  }
}

impl State<ParallelStoreMbt> for ParallelStoreState {
  fn from_driver(driver: &ParallelStoreMbt) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for ParallelStoreMbt {
  type State = ParallelStoreState;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  field: &'static str,
  model: String,
  rust: String,
}

fn first_diff(action: &str, model: &ParallelStoreState, rust: &ParallelStoreState) -> Option<Divergence> {
  if model.journal_blocked_ops != rust.journal_blocked_ops {
    return Some(Divergence {
      action: action.into(),
      field: "journalBlockedOps",
      model: model.journal_blocked_ops.to_string(),
      rust: rust.journal_blocked_ops.to_string(),
    });
  }
  if model.snapshot_blocked_calls != rust.snapshot_blocked_calls {
    return Some(Divergence {
      action: action.into(),
      field: "snapshotBlockedCalls",
      model: model.snapshot_blocked_calls.to_string(),
      rust: rust.snapshot_blocked_calls.to_string(),
    });
  }
  if model != rust {
    return Some(Divergence {
      action: action.into(),
      field: "state",
      model: format!("{model:?}"),
      rust: format!("{rust:?}"),
    });
  }
  None
}

#[derive(Default)]
struct Observation {
  action: String,
  trace_diverged: bool,
  divergences: Vec<Divergence>,
}

struct ObservedState {
  state: Option<ParallelStoreState>,
  observation: Option<Rc<RefCell<Observation>>>,
}

impl fmt::Debug for ObservedState {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.state.fmt(f)
  }
}

impl<'de> Deserialize<'de> for ObservedState {
  fn deserialize<De: Deserializer<'de>>(deserializer: De) -> Result<Self, De::Error> {
    ParallelStoreState::deserialize(deserializer).map(|state| Self { state: Some(state), observation: None })
  }
}

impl PartialEq for ObservedState {
  fn eq(&self, other: &Self) -> bool {
    let (model, implementation) = if self.observation.is_some() { (other, self) } else { (self, other) };
    if let (Some(model_state), Some(impl_state), Some(observation)) =
      (&model.state, &implementation.state, implementation.observation.as_ref())
    {
      let mut obs = observation.borrow_mut();
      if !obs.trace_diverged {
        if let Some(div) = first_diff(&obs.action, model_state, impl_state) {
          obs.divergences.push(div);
          obs.trace_diverged = true;
        }
      }
    }
    true
  }
}

struct ObservingDriver {
  inner: ParallelStoreMbt,
  observation: Rc<RefCell<Observation>>,
}

impl ReplayDriver for ObservingDriver {
  type State = ObservedState;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    let should_run = {
      let mut obs = self.observation.borrow_mut();
      if matches!(action, "init" | "initSingleWorkerJournal" | "initSingleWorkerSnapshot") {
        obs.trace_diverged = false;
      }
      if obs.trace_diverged {
        false
      } else {
        obs.action = action.to_owned();
        true
      }
    };
    if should_run {
      ReplayDriver::step(&mut self.inner, step)?;
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    if self.observation.borrow().trace_diverged {
      return Ok(ObservedState { state: None, observation: Some(Rc::clone(&self.observation)) });
    }
    Ok(ObservedState { state: Some(self.inner.snapshot()), observation: Some(Rc::clone(&self.observation)) })
  }
}

impl Driver for ObservingDriver {
  type State = ObservedState;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ObservingDriver> for ObservedState {
  fn from_driver(driver: &ObservingDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn replay_mutant(name: &str, init_action: &str) -> Vec<Divergence> {
  let observation = Rc::new(RefCell::new(Observation::default()));
  let observer = ObservingDriver { inner: ParallelStoreMbt::new(), observation: Rc::clone(&observation) };
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("persistence_file_store_parallel_contract/{init_action}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, observer)
    },
    | ReplayMode::Live => {
      let cfg = Config {
        test_name: format!("persistence_file_store_parallel_{name}"),
        gen_config: RunConfig {
          spec: SPEC.into(),
          main: Some("persistence_file_store_parallel".into()),
          init: Some(init_action.into()),
          step: None,
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.into(),
        },
      };
      run_test(observer, cfg)
    },
  };
  outcome.unwrap_or_else(|err| panic!("mutant `{name}` runner error: {err:#}"));
  let found = observation.borrow().divergences.clone();
  assert!(!found.is_empty(), "mutant `{name}` produced zero divergences");
  found
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_file_store_parallel_matches_quint_spec() {
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => ItfRunner::replay_entry(
      Path::new(env!("CARGO_MANIFEST_DIR")),
      "persistence_file_store_parallel_contract/init",
      ParallelStoreMbt::new(),
    ),
    | ReplayMode::Live => {
      let cfg = Config {
        test_name: "persistence_file_store_parallel".into(),
        gen_config: RunConfig {
          spec: SPEC.into(),
          main: Some("persistence_file_store_parallel".into()),
          init: None,
          step: None,
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.into(),
        },
      };
      run_test(ParallelStoreMbt::new(), cfg)
    },
  };
  outcome.unwrap_or_else(|err| panic!("positive quint-connect replay failed: {err:#}"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_file_store_parallel_rejects_mutants() {
  for single_journal in replay_mutant("single-worker-journal", "initSingleWorkerJournal") {
    assert_eq!(
      single_journal.action, "journalOpWhileReadBlocked",
      "unexpected action for single-worker journal mutant: {single_journal:?}"
    );
    assert_eq!(
      (single_journal.field, single_journal.model.as_str(), single_journal.rust.as_str()),
      ("journalBlockedOps", "1", "0"),
      "single-worker journal mutant mismatch: {single_journal:?}"
    );
  }

  for single_snapshot in replay_mutant("single-worker-snapshot", "initSingleWorkerSnapshot") {
    assert_eq!(
      single_snapshot.action, "snapshotOpWhileCallBlocked",
      "unexpected action for single-worker snapshot mutant: {single_snapshot:?}"
    );
    assert_eq!(
      (single_snapshot.field, single_snapshot.model.as_str(), single_snapshot.rust.as_str()),
      ("snapshotBlockedCalls", "1", "0"),
      "single-worker snapshot mutant mismatch: {single_snapshot:?}"
    );
  }
}

/// Runs file work as `inner` does, and holds up the next task once when told to, as a busy disk does.
struct SlowDisk {
  inner: Arc<dyn TaskExecutor>,
  stalls_next: AtomicBool,
}

impl SlowDisk {
  fn new() -> Arc<Self> {
    Arc::new(Self { inner: file_dispatcher(), stalls_next: AtomicBool::new(false) })
  }
}

impl TaskExecutor for SlowDisk {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    if self.stalls_next.swap(false, Ordering::SeqCst) {
      self.inner.execute(Box::new(move || {
        thread::sleep(dilated(Duration::from_millis(300)));
        task();
      }))
    } else {
      self.inner.execute(task)
    }
  }
}

/// Slow file work overlaps the held call all the same, so the replay must not take it for blocked (#3223).
#[test]
fn slow_file_work_does_not_count_as_blocked() {
  let (journal_disk, snapshot_disk) = (SlowDisk::new(), SlowDisk::new());
  let mut driver =
    ParallelStoreMbt::on(Arc::clone(&journal_disk) as _, Arc::clone(&snapshot_disk) as _, dilated(CALL_LIMIT));

  driver.do_block_journal_read();
  journal_disk.stalls_next.store(true, Ordering::SeqCst);
  driver.do_journal_op_while_read_blocked();
  driver.do_unblock_journal_read();
  driver.do_block_snapshot_call();
  snapshot_disk.stalls_next.store(true, Ordering::SeqCst);
  driver.do_snapshot_op_while_call_blocked();
  driver.do_unblock_snapshot_call();

  let expected = ParallelStoreState {
    journal_read_blocked: false,
    journal_reads_completed: 1,
    journal_concurrent_ops_completed: 1,
    journal_blocked_ops: 0,
    snapshot_call_blocked: false,
    snapshot_calls_completed: 1,
    snapshot_concurrent_calls_completed: 1,
    snapshot_blocked_calls: 0,
  };
  assert_eq!(driver.snapshot(), expected);
}

/// Runs file work one task at a time, as the stores did before #2479.
struct OneThread(Sender<Box<dyn FnOnce() + Send>>);

impl OneThread {
  fn new() -> Arc<Self> {
    let (tasks, queue) = mpsc::channel::<Box<dyn FnOnce() + Send>>();
    thread::spawn(move || queue.into_iter().for_each(|task| task()));
    Arc::new(Self(tasks))
  }
}

impl TaskExecutor for OneThread {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.0.send(task).expect("the thread runs");
    Ok(())
  }
}

/// The replay still sees a store whose calls wait for the held one. The limit may be short here, because
/// these calls cannot complete before the held one is released.
#[test]
fn calls_behind_the_held_one_count_as_blocked() {
  let limit = dilated(Duration::from_millis(100));
  let mut driver = ParallelStoreMbt::on(OneThread::new(), OneThread::new(), limit);

  driver.do_block_journal_read();
  driver.do_journal_op_while_read_blocked();
  driver.do_unblock_journal_read();
  driver.do_block_snapshot_call();
  driver.do_snapshot_op_while_call_blocked();
  driver.do_unblock_snapshot_call();

  let expected = ParallelStoreState {
    journal_read_blocked: false,
    journal_reads_completed: 1,
    journal_concurrent_ops_completed: 0,
    journal_blocked_ops: 1,
    snapshot_call_blocked: false,
    snapshot_calls_completed: 1,
    snapshot_concurrent_calls_completed: 0,
    snapshot_blocked_calls: 1,
  };
  assert_eq!(driver.snapshot(), expected);
}
