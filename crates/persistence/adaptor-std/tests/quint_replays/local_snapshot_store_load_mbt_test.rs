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
//! `specs/interface/local_snapshot_store_load_contract.qnt` over real `LocalSnapshotStore` files
//! on disk (#2603), with named-divergence negative controls for three broken behaviors.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  env, fmt, fs, io,
  num::NonZeroUsize,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_persistence_adaptor_std::storage::LocalSnapshotStore;
use fraktor_persistence_port::snapshot::{SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use fraktor_persistence_tck::{drive_port_future, file_dispatcher};
use fraktor_persistence_testkit::dilated;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Deserializer};

use crate::mbt_support_test::pick;

const SPEC: &str = "specs/interface/local_snapshot_store_load_contract.qnt";
const SEED: &str = "0x2603";
const POSITIVE_SAMPLES: usize = 35;
const POSITIVE_STEPS: usize = 18;
const RELIST_SEED: &str = "0x2604";
const MUTANT_SAMPLES: usize = 40;
const MUTANT_STEPS: usize = 20;
const TARGET_PID: &str = "orders";
const FOREIGN_PID: &str = "other-entity";

static NEXT_MBT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let id = NEXT_MBT_DIR.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-lss-load-mbt-{prefix}-{}-{id}", process::id()));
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

fn snapshot_record(pid: &str, seq: u64) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    timestamp_millis: seq,
    payload: vec![seq as u8, 0xAA, 0xBB],
    serializer_id: 7,
    manifest: format!("snap-{seq}"),
  }
}

fn io_timeout() -> Duration {
  dilated(Duration::from_secs(5))
}

#[derive(Debug)]
enum LoadEvent {
  AttemptFailed { seq: u64, is_not_found: bool, remaining: usize },
  Completed(Result<Option<u64>, String>),
}

type HookSlot = Arc<Mutex<Option<(Sender<LoadEvent>, Receiver<()>)>>>;

struct InFlightLoad {
  events_rx: Receiver<LoadEvent>,
  resume_tx: Option<Sender<()>>,
  abandoned: Arc<AtomicBool>,
  handle: Option<JoinHandle<()>>,
  /// First event after a re-listing, kept for the `attemptNext` step that it belongs to.
  relisted_attempt: Option<LoadEvent>,
}

impl InFlightLoad {
  /// Lets the load paused in the failure hook go on, and waits for its next event.
  fn resume(&self) -> LoadEvent {
    self.resume_tx.as_ref().expect("resume channel").send(()).expect("resume paused load");
    self.next_event()
  }

  fn next_event(&self) -> LoadEvent {
    self.events_rx.recv_timeout(io_timeout()).expect("load event")
  }

  fn abort(&mut self) {
    self.abandoned.store(true, Ordering::Release);
    self.resume_tx.take();
    if let Some(handle) = self.handle.take() {
      drop(handle.join());
    }
  }
}

impl Drop for InFlightLoad {
  fn drop(&mut self) {
    self.abort();
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LoadContractState {
  phase: String,
  attempts: i64,
  attempts_in_listing: i64,
  relists: i64,
  last_attempted_seq: i64,
  remaining_attempts: i64,
  outcome: String,
  loaded_seq: i64,
  last_error_kind: String,
  foreign_count: i64,
}

impl LoadContractState {
  fn first_mismatch(&self, rust: &Self) -> Option<(&'static str, String, String)> {
    let fields: [(&'static str, String, String); 10] = [
      // First, so that a store that lists again is told apart from one with attempts left.
      ("relists", self.relists.to_string(), rust.relists.to_string()),
      ("phase", self.phase.clone(), rust.phase.clone()),
      ("attempts", self.attempts.to_string(), rust.attempts.to_string()),
      ("attemptsInListing", self.attempts_in_listing.to_string(), rust.attempts_in_listing.to_string()),
      ("lastAttemptedSeq", self.last_attempted_seq.to_string(), rust.last_attempted_seq.to_string()),
      ("remainingAttempts", self.remaining_attempts.to_string(), rust.remaining_attempts.to_string()),
      ("outcome", self.outcome.clone(), rust.outcome.clone()),
      ("loadedSeq", self.loaded_seq.to_string(), rust.loaded_seq.to_string()),
      ("lastErrorKind", self.last_error_kind.clone(), rust.last_error_kind.clone()),
      ("foreignCount", self.foreign_count.to_string(), rust.foreign_count.to_string()),
    ];
    fields.into_iter().find(|(_, expected, actual)| expected != actual)
  }
}

struct LocalSnapshotStoreLoadMbt {
  dir: Option<TempDir>,
  store: Option<Arc<LocalSnapshotStore>>,
  hook_slot: HookSlot,
  in_flight: Option<InFlightLoad>,
  foreign_files: Vec<PathBuf>,
  next_foreign_id: u64,
  phase: String,
  attempts: i64,
  attempts_in_listing: i64,
  relists: i64,
  last_attempted_seq: i64,
  remaining_attempts: i64,
  outcome: String,
  loaded_seq: i64,
  last_error_kind: String,
  /// Outcomes of the loads that the store completed after it listed the directory again.
  relisted_outcomes: Rc<RefCell<BTreeSet<String>>>,
}

impl LocalSnapshotStoreLoadMbt {
  fn new() -> Self {
    Self {
      dir: None,
      store: None,
      hook_slot: Arc::new(Mutex::new(None)),
      in_flight: None,
      foreign_files: Vec::new(),
      next_foreign_id: 0,
      phase: "idle".into(),
      attempts: 0,
      attempts_in_listing: 0,
      relists: 0,
      last_attempted_seq: 0,
      remaining_attempts: 0,
      outcome: "none".into(),
      loaded_seq: 0,
      last_error_kind: "none".into(),
      relisted_outcomes: Rc::default(),
    }
  }

  fn reset_store(&mut self) {
    if let Some(mut load) = self.in_flight.take() {
      load.abort();
    }
    *self.hook_slot.lock().expect("hook slot") = None;
    self.store = None;
    self.dir = None;

    let dir = TempDir::new("replay");
    let slot = Arc::clone(&self.hook_slot);
    let max_attempts = NonZeroUsize::new(3).expect("non-zero max load attempts");
    let store = LocalSnapshotStore::open_with(dir.path(), file_dispatcher(), max_attempts, move |failure| {
      let guard = slot.lock().expect("hook slot");
      if let Some((events_tx, resume_rx)) = guard.as_ref() {
        let event = LoadEvent::AttemptFailed {
          seq: failure.sequence_nr,
          is_not_found: failure.error.kind() == io::ErrorKind::NotFound,
          remaining: failure.remaining_attempts,
        };
        drop(events_tx.send(event));
        match resume_rx.recv() {
          | Ok(()) | Err(_) => {},
        }
      }
    })
    .expect("open LocalSnapshotStore");

    self.dir = Some(dir);
    self.store = Some(Arc::new(store));
    self.foreign_files.clear();
    self.next_foreign_id = 0;
    self.reset_load_fields();
  }

  fn reset_load_fields(&mut self) {
    self.phase = "idle".into();
    self.attempts = 0;
    self.attempts_in_listing = 0;
    self.relists = 0;
    self.last_attempted_seq = 0;
    self.remaining_attempts = 0;
    self.outcome = "none".into();
    self.loaded_seq = 0;
    self.last_error_kind = "none".into();
  }

  fn store(&self) -> &Arc<LocalSnapshotStore> {
    self.store.as_ref().expect("store initialized")
  }

  fn find_target_snapshot_path(&self, seq: u64) -> Option<PathBuf> {
    let suffix = format!("_{seq:020}_{seq:020}.snap");
    for entry in fs::read_dir(self.store().root_dir()).expect("read snapshot dir") {
      let path = entry.expect("dir entry").path();
      if path.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.ends_with(&suffix)) {
        return Some(path);
      }
    }
    None
  }

  fn has_any_target_snapshot(&self) -> bool {
    (1..=4).any(|seq| self.find_target_snapshot_path(seq).is_some())
  }

  fn write_valid(&self, seq: u64) {
    drive_port_future(self.store().save_snapshot(snapshot_record(TARGET_PID, seq)), io_timeout())
      .expect("save_snapshot completed")
      .expect("save_snapshot succeeded");
  }

  fn write_damaged(&self, seq: u64) {
    self.write_valid(seq);
    let path = self.find_target_snapshot_path(seq).expect("saved snapshot file exists");
    fs::write(path, b"corrupt-snapshot-bytes").expect("corrupt snapshot file");
  }

  fn delete_snapshot(&self, seq: u64) {
    let path = self.find_target_snapshot_path(seq).expect("snapshot file to delete exists");
    fs::remove_file(path).expect("remove snapshot file");
  }

  fn add_foreign(&mut self) {
    self.next_foreign_id += 1;
    let id = self.next_foreign_id;
    if id % 2 == 1 {
      let path = self.store().root_dir().join(format!("foreign-{id}.txt"));
      fs::write(&path, b"not-a-snapshot").expect("write foreign text file");
      self.foreign_files.push(path);
    } else {
      let foreign_seq = 100 + id;
      drive_port_future(self.store().save_snapshot(snapshot_record(FOREIGN_PID, foreign_seq)), io_timeout())
        .expect("save foreign snapshot completed")
        .expect("save foreign snapshot succeeded");
      let suffix = format!("_{foreign_seq:020}_{foreign_seq:020}.snap");
      let path = fs::read_dir(self.store().root_dir())
        .expect("read snapshot dir")
        .filter_map(|e| e.ok().map(|entry| entry.path()))
        .find(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.ends_with(&suffix)))
        .expect("foreign snapshot file exists");
      self.foreign_files.push(path);
    }
  }

  fn remove_foreign(&mut self) {
    let path = self.foreign_files.pop().expect("foreign file to remove");
    fs::remove_file(path).expect("remove foreign file");
  }

  fn list_matching(&mut self) {
    self.reset_load_fields();
    if self.has_any_target_snapshot() {
      self.phase = "listed".into();
    } else {
      let loaded = drive_port_future(self.store().load_snapshot(TARGET_PID, SnapshotSelection::latest()), io_timeout())
        .expect("empty load_snapshot completed")
        .expect("empty load_snapshot succeeded");
      assert_eq!(loaded, None, "empty directory must load None");
      self.phase = "done".into();
      self.outcome = "empty".into();
    }
  }

  /// Resumes the load paused after its last `NotFound` failure and reports what the store decided.
  fn relist_matching(&mut self) {
    let load = self.in_flight.as_mut().expect("in-flight load paused before relist");
    match load.resume() {
      | LoadEvent::Completed(Err(_)) => {
        // The store gave up with the last failure instead of listing the directory again.
        self.finish_in_flight();
        self.phase = "done".into();
        self.outcome = "failed".into();
      },
      | LoadEvent::Completed(Ok(None)) => {
        self.finish_in_flight();
        self.relists += 1;
        self.attempts_in_listing = 0;
        self.phase = "done".into();
        self.outcome = "empty".into();
      },
      | event => {
        load.relisted_attempt = Some(event);
        self.relists += 1;
        self.attempts_in_listing = 0;
        self.phase = "listed".into();
      },
    }
  }

  fn finish_in_flight(&mut self) {
    if let Some(mut load) = self.in_flight.take() {
      load.resume_tx.take();
      if let Some(handle) = load.handle.take() {
        handle.join().expect("join load worker");
      }
    }
    *self.hook_slot.lock().expect("hook slot") = None;
  }

  fn spawn_load(&mut self) {
    let (events_tx, events_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    *self.hook_slot.lock().expect("hook slot") = Some((events_tx.clone(), resume_rx));
    let store = Arc::clone(self.store());
    let abandoned = Arc::new(AtomicBool::new(false));
    let worker_abandoned = Arc::clone(&abandoned);
    let handle = thread::spawn(move || {
      // The failure hook pauses this load between model steps, so an elapsed wait is no verdict here:
      // the replay thread times each step from the moment it starts or resumes the load.
      let mut load = store.load_snapshot(TARGET_PID, SnapshotSelection::latest());
      let res = loop {
        if let Some(res) = drive_port_future(&mut load, io_timeout()) {
          break res;
        }
        if worker_abandoned.load(Ordering::Acquire) {
          return;
        }
      };
      let mapped = res.map(|opt| opt.map(|rec| rec.sequence_nr)).map_err(|err| err.to_string());
      drop(events_tx.send(LoadEvent::Completed(mapped)));
    });
    self.in_flight = Some(InFlightLoad {
      events_rx,
      resume_tx: Some(resume_tx),
      abandoned,
      handle: Some(handle),
      relisted_attempt: None,
    });
  }

  fn attempt_next(&mut self) {
    let event = if let Some(load) = &mut self.in_flight {
      load.relisted_attempt.take().unwrap_or_else(|| load.resume())
    } else {
      self.spawn_load();
      self.in_flight.as_ref().expect("in-flight load").next_event()
    };

    match event {
      | LoadEvent::Completed(Ok(Some(seq))) => {
        self.finish_in_flight();
        self.attempts += 1;
        self.attempts_in_listing += 1;
        self.last_attempted_seq = seq as i64;
        self.remaining_attempts = 0;
        self.phase = "done".into();
        self.outcome = "loaded".into();
        self.loaded_seq = seq as i64;
        self.last_error_kind = "none".into();
      },
      | LoadEvent::Completed(Ok(None)) => {
        self.finish_in_flight();
        self.phase = "done".into();
        self.outcome = "empty".into();
        self.loaded_seq = 0;
        self.remaining_attempts = 0;
      },
      | LoadEvent::Completed(Err(err)) => {
        panic!("unexpected load error without prior on_load_failure callback: {err}");
      },
      | LoadEvent::AttemptFailed { seq, is_not_found, remaining } => {
        self.attempts += 1;
        self.attempts_in_listing += 1;
        self.last_attempted_seq = seq as i64;
        self.remaining_attempts = remaining as i64;
        self.last_error_kind = if is_not_found { "missing".into() } else { "damaged".into() };
        self.loaded_seq = 0;

        if remaining > 0 {
          self.phase = "listed".into();
          self.outcome = "none".into();
        } else if is_not_found {
          // The hook runs before the store decides; `relist_matching` observes the decision.
          self.phase = "relisting".into();
          self.outcome = "none".into();
        } else {
          // Last attempt failed with a non-NotFound error: unblock callback and collect Err.
          match self.in_flight.as_ref().expect("in-flight load").resume() {
            | LoadEvent::Completed(Err(_)) => {
              self.finish_in_flight();
              self.phase = "done".into();
              self.outcome = "failed".into();
            },
            | other => panic!("expected Completed(Err(_)) after final damaged attempt, got {other:?}"),
          }
        }
      },
    }
  }

  fn snapshot(&self) -> LoadContractState {
    LoadContractState {
      phase: self.phase.clone(),
      attempts: self.attempts,
      attempts_in_listing: self.attempts_in_listing,
      relists: self.relists,
      last_attempted_seq: self.last_attempted_seq,
      remaining_attempts: self.remaining_attempts,
      outcome: self.outcome.clone(),
      loaded_seq: self.loaded_seq,
      last_error_kind: self.last_error_kind.clone(),
      foreign_count: self.foreign_files.len() as i64,
    }
  }
}

impl ReplayDriver for LocalSnapshotStoreLoadMbt {
  type State = LoadContractState;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "init" | "initFailOnFirstDamaged" | "initCountForeignAsAttempt" | "initNeverRelist" => self.reset_store(),
      | "writeValid" => {
        let seq: u64 = pick(step, "seq");
        self.write_valid(seq);
      },
      | "writeDamaged" => {
        let seq: u64 = pick(step, "seq");
        self.write_damaged(seq);
      },
      | "deleteSnapshot" => {
        let seq: u64 = pick(step, "seq");
        self.delete_snapshot(seq);
      },
      | "addForeign" => self.add_foreign(),
      | "removeForeign" => self.remove_foreign(),
      | "listMatching" => self.list_matching(),
      | "relistMatching" => self.relist_matching(),
      | "attemptNext" => self.attempt_next(),
      | "resetLoad" => self.reset_load_fields(),
      | action => panic!("unexpected Quint action: {action}"),
    }
    if self.phase == "done" && self.relists > 0 {
      self.relisted_outcomes.borrow_mut().insert(self.outcome.clone());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.snapshot())
  }
}

impl Driver for LocalSnapshotStoreLoadMbt {
  type State = LoadContractState;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<LocalSnapshotStoreLoadMbt> for LoadContractState {
  fn from_driver(driver: &LocalSnapshotStoreLoadMbt) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  field: &'static str,
  model: String,
  rust: String,
}

#[derive(Default)]
struct Observation {
  last_action: String,
  trace_diverged: bool,
  divergences: Vec<Divergence>,
}

struct ObservedState {
  state: Option<LoadContractState>,
  observation: Option<Rc<RefCell<Observation>>>,
}

impl fmt::Debug for ObservedState {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ObservedState").field("state", &self.state).finish()
  }
}

impl<'de> Deserialize<'de> for ObservedState {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    LoadContractState::deserialize(deserializer).map(|state| Self { state: Some(state), observation: None })
  }
}

impl PartialEq for ObservedState {
  fn eq(&self, other: &Self) -> bool {
    let (model, rust, observation) = match (&self.observation, &other.observation) {
      | (None, Some(obs)) => (&self.state, &other.state, obs),
      | (Some(obs), None) => (&other.state, &self.state, obs),
      | _ => return self.state == other.state,
    };
    let (Some(model), Some(rust)) = (model, rust) else {
      return true;
    };
    let mut obs = observation.borrow_mut();
    if obs.trace_diverged {
      return true;
    }
    if let Some((field, model_val, rust_val)) = model.first_mismatch(rust) {
      let action = obs.last_action.clone();
      obs.divergences.push(Divergence { action, field, model: model_val, rust: rust_val });
      obs.trace_diverged = true;
    }
    true
  }
}

struct ObservingDriver {
  inner: LocalSnapshotStoreLoadMbt,
  observation: Rc<RefCell<Observation>>,
  never_relist: bool,
}

impl ReplayDriver for ObservingDriver {
  type State = ObservedState;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    let is_init = matches!(action, "init" | "initFailOnFirstDamaged" | "initCountForeignAsAttempt" | "initNeverRelist");
    {
      let mut obs = self.observation.borrow_mut();
      obs.last_action = action.to_owned();
      if is_init {
        obs.trace_diverged = false;
      }
    }
    if is_init || !self.observation.borrow().trace_diverged {
      ReplayDriver::step(&mut self.inner, step)?;
      if self.never_relist && self.inner.phase == "relisting" {
        // This model ends the load here, so no later step resumes it: observe the store's decision now.
        self.inner.relist_matching();
      }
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
  let observer = ObservingDriver {
    inner: LocalSnapshotStoreLoadMbt::new(),
    observation: Rc::clone(&observation),
    never_relist: init_action == "initNeverRelist",
  };
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("local_snapshot_store_load_contract/{init_action}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, observer)
    },
    | ReplayMode::Live => {
      let cfg = Config {
        test_name: format!("local_snapshot_store_load_{name}"),
        gen_config: RunConfig {
          spec: SPEC.into(),
          main: Some("local_snapshot_store_load".into()),
          init: Some(init_action.into()),
          step: None,
          max_samples: Some(MUTANT_SAMPLES),
          max_steps: Some(MUTANT_STEPS),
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

fn replay_positive(entry: &str, step: Option<&str>, seed: &str, driver: LocalSnapshotStoreLoadMbt) {
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("local_snapshot_store_load_contract/{entry}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let cfg = Config {
        test_name: format!("local_snapshot_store_load_{entry}"),
        gen_config: RunConfig {
          spec: SPEC.into(),
          main: Some("local_snapshot_store_load".into()),
          init: None,
          step: step.map(Into::into),
          max_samples: Some(POSITIVE_SAMPLES),
          max_steps: Some(POSITIVE_STEPS),
          seed: seed.into(),
        },
      };
      run_test(driver, cfg)
    },
  };
  outcome.unwrap_or_else(|err| panic!("positive quint-connect replay `{entry}` failed: {err:#}"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn local_snapshot_store_load_matches_quint_spec() {
  replay_positive("init", None, SEED, LocalSnapshotStoreLoadMbt::new());

  let driver = LocalSnapshotStoreLoadMbt::new();
  let relisted_outcomes = Rc::clone(&driver.relisted_outcomes);
  replay_positive("relistStep", Some("relistStep"), RELIST_SEED, driver);
  assert_eq!(
    *relisted_outcomes.borrow(),
    BTreeSet::from(["empty", "failed", "loaded"].map(String::from)),
    "the walks of `relistStep` must complete re-listed loads with every outcome"
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn local_snapshot_store_load_rejects_mutants() {
  for div in replay_mutant("fail-on-first-damaged", "initFailOnFirstDamaged") {
    assert_eq!(div.action, "attemptNext", "unexpected action for fail-on-first-damaged mutant: {div:?}");
    assert_eq!(
      (div.field, div.model.as_str(), div.rust.as_str()),
      ("phase", "done", "listed"),
      "fail-on-first-damaged mutant mismatch: {div:?}"
    );
  }

  for div in replay_mutant("count-foreign-as-attempt", "initCountForeignAsAttempt") {
    assert_eq!(div.action, "attemptNext", "unexpected action for count-foreign-as-attempt mutant: {div:?}");
    assert!(
      matches!(
        (div.field, div.model.as_str(), div.rust.as_str()),
        ("phase", "done", "listed") | ("remainingAttempts", "1", "2")
      ),
      "count-foreign-as-attempt mutant mismatch: {div:?}"
    );
  }

  for div in replay_mutant("never-relist", "initNeverRelist") {
    assert_eq!(div.action, "attemptNext", "unexpected action for never-relist mutant: {div:?}");
    assert_eq!(
      (div.field, div.model.as_str(), div.rust.as_str()),
      ("relists", "0", "1"),
      "never-relist mutant mismatch: {div:?}"
    );
  }
}
