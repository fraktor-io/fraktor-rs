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

//! Plugin TCK conformance, crash recovery, registry wiring, and synchronous driver tests (#945).

use std::{
  env,
  fs::{self, OpenOptions},
  future::{pending, ready, Future, Ready},
  io::Write,
  panic::{catch_unwind, AssertUnwindSafe},
  path::{Path, PathBuf},
  pin::Pin,
  process,
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc,
  },
  task::{Context, Poll, Waker},
  thread,
  time::Duration,
};

use fraktor_persistence_adaptor_std::{
  driver::{DriverError, DriverShutdown, SyncDriver},
  storage::{FileDurableStateStore, FileJournal, LocalSnapshotStore},
  StdPluginRegistry,
};
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, ReplayRead},
  read_journal::{ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId, PersistencePluginRegistry,
};
use fraktor_persistence_testkit::{
  dilated,
  fault::WakeGate,
  memory::InMemoryJournal,
  tck::{DurableStateStoreTck, JournalTck, SnapshotStoreTck, TckMode},
};

static NEXT_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let id = NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-persist-{prefix}-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).ok();
  }
}

fn plugin_id(raw: &str) -> PersistencePluginId {
  PersistencePluginId::new(raw).expect("valid plugin id")
}

fn journal_rec(pid: &str, seq: u64, writer: &str, deleted: bool) -> JournalRecord {
  JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    payload: vec![seq as u8, 0xAB],
    serializer_id: 1,
    manifest: "evt".into(),
    adapter_manifest: format!("adp-{seq}"),
    writer_uuid: writer.into(),
    timestamp_millis: seq * 100,
    tags: vec!["tag-a".into(), "tag-b".into()],
    deleted,
  }
}

fn snap_rec(pid: &str, seq: u64, ts: u64) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    timestamp_millis: ts,
    payload: ts.to_be_bytes().to_vec(),
    serializer_id: 7,
    manifest: "snap".into(),
  }
}

fn state_rec(pid: &str, rev: u64, tag: &str) -> DurableStateRecord {
  DurableStateRecord {
    persistence_id: pid.into(),
    revision: rev,
    payload: rev.to_le_bytes().to_vec(),
    serializer_id: 3,
    manifest: "state".into(),
    tag: tag.into(),
    timestamp_millis: rev * 50,
  }
}

fn replay_req(pid: &str, from: u64, to: u64, max: u64) -> ReplayRead<'_> {
  ReplayRead {
    persistence_id: pid,
    session_id: 1,
    batch_id: 1,
    from_sequence_nr: from,
    to_sequence_nr: to,
    raw_offset: 0,
    max,
  }
}

#[test]
fn file_plugins_pass_full_plugin_tck_in_isolated_temp_dirs() {
  for mode in TckMode::all() {
    let mut dirs = Vec::new();
    JournalTck::run_mode(mode, || {
      let dir = TempDir::new("journal-tck");
      let store = FileJournal::open(dir.path()).expect("open file journal");
      dirs.push(dir);
      store
    });
    SnapshotStoreTck::run_mode(mode, || {
      let dir = TempDir::new("snap-tck");
      let store = LocalSnapshotStore::open(dir.path()).expect("open snapshot store");
      dirs.push(dir);
      store
    });
    DurableStateStoreTck::run_mode(mode, || {
      let dir = TempDir::new("state-tck");
      let store = FileDurableStateStore::open(dir.path()).expect("open durable state store");
      dirs.push(dir);
      store
    });
    assert!(!dirs.is_empty(), "isolated temp dirs must be created for {mode:?}");
  }
}

struct StubReadJournal;

impl ReadJournalPort for StubReadJournal {
  type ChangesFuture<'a> = Ready<Result<Vec<ReadJournalChange>, ReadJournalError>>;
  type EventsByIdFuture<'a> = Ready<Result<Vec<ReadJournalEnvelope>, ReadJournalError>>;
  type EventsByTagFuture<'a> = Ready<Result<Vec<ReadJournalEnvelope>, ReadJournalError>>;
  type IdsFuture<'a> = Ready<Result<Vec<String>, ReadJournalError>>;

  fn persistence_ids<'a>(&'a self, _: Option<&'a str>, _: usize) -> Self::IdsFuture<'a> {
    ready(Ok(Vec::new()))
  }

  fn events_by_persistence_id<'a>(&'a self, _: &'a str, _: u64, _: u64, _: usize) -> Self::EventsByIdFuture<'a> {
    ready(Ok(Vec::new()))
  }

  fn events_by_tag<'a>(&'a self, _: &'a str, _: &'a ReadJournalOffset, _: usize) -> Self::EventsByTagFuture<'a> {
    ready(Ok(Vec::new()))
  }

  fn durable_state_changes<'a>(&'a self, _: &'a str, _: &'a ReadJournalOffset, _: usize) -> Self::ChangesFuture<'a> {
    ready(Ok(Vec::new()))
  }
}

#[test]
fn sync_driver_covers_direct_and_registry_paths_and_missing_plugin_errors() {
  let root = TempDir::new("registry-all");
  let (j_id, s_id, d_id, rj_id, missing) = (
    plugin_id("std.journal"),
    plugin_id("std.snapshot"),
    plugin_id("std.durable"),
    plugin_id("std.read-journal"),
    plugin_id("std.missing"),
  );
  let driver = SyncDriver::new().with_timeout(dilated(Duration::from_secs(5)));

  let mut reg =
    StdPluginRegistry::with_file_plugins(root.path(), j_id.clone(), s_id.clone(), d_id.clone()).expect("open registry");
  assert_eq!(
    (reg.default_journal_id(), reg.default_snapshot_store_id(), reg.default_durable_state_store_id()),
    (Some(&j_id), Some(&s_id), Some(&d_id))
  );
  assert_eq!(reg.default_read_journal_id(), None);
  assert!(reg.read_journal(&missing).is_none());
  reg.register_read_journal(rj_id.clone(), StubReadJournal);
  reg.set_default_read_journal(rj_id.clone());
  assert_eq!(reg.default_read_journal_id(), Some(&rj_id));
  assert!(reg.read_journal(&rj_id).is_some());

  for (pid, seq) in [("orders", 1u64), ("ledger", 1)] {
    let batch = JournalWriteBatch::new(pid.into(), vec![journal_rec(pid, seq, "w1", false)]).expect("batch");
    assert_eq!(
      driver.drive_journal(&mut reg, None, |j| j.write_messages_erased(vec![batch])).expect("driver").expect("write"),
      vec![Ok(())]
    );
    assert_eq!(
      driver
        .drive_journal(&mut reg, Some(&j_id), |j| j.read_highest_sequence_nr_erased(pid, 0))
        .expect("driver")
        .expect("high"),
      seq
    );
    assert_eq!(
      driver
        .drive_journal_replay(&mut reg, None, |j| j.replay_messages_erased(replay_req(pid, 1, seq, 5)))
        .expect("driver")
        .expect("replay")
        .len(),
      1
    );
    driver.drive_journal(&mut reg, None, |j| j.delete_messages_to_erased(pid, seq)).expect("driver").expect("delete");

    let snap = snap_rec(pid, seq, 100);
    driver
      .drive_snapshot_store(&mut reg, None, |s| s.save_snapshot_erased(snap.clone()))
      .expect("driver")
      .expect("save");
    assert_eq!(
      driver
        .drive_snapshot_store(&mut reg, Some(&s_id), |s| s.load_snapshot_erased(pid, SnapshotSelection::latest()))
        .expect("driver")
        .expect("load"),
      Some(snap)
    );
    driver
      .drive_snapshot_store(&mut reg, None, |s| s.delete_snapshot_erased(pid, seq, Some(100)))
      .expect("driver")
      .expect("del");

    let st = state_rec(pid, seq, "v1");
    driver
      .drive_durable_state_store(&mut reg, None, |s| s.upsert_object_erased(st.clone()))
      .expect("driver")
      .expect("upsert");
    assert_eq!(
      driver
        .drive_durable_state_store(&mut reg, Some(&d_id), |s| s.get_object_erased(pid))
        .expect("driver")
        .expect("get"),
      (Some(st), seq)
    );
    driver
      .drive_durable_state_store(&mut reg, None, |s| s.delete_object_erased(pid, Some(seq + 1)))
      .expect("driver")
      .expect("delete");
  }

  assert!(matches!(
    driver.drive_journal(&mut reg, Some(&missing), |j| j.write_messages_erased(Vec::new())).expect("driver"),
    Err(JournalError::Unavailable(_))
  ));
  assert!(matches!(
    driver.drive_journal_replay(&mut reg, Some(&missing), |j| j.replay_messages_erased(replay_req("o", 1, 1, 5))).expect("driver"),
    Err(err) if matches!(err.cause, JournalError::Unavailable(_))
  ));
  assert!(matches!(
    driver
      .drive_snapshot_store(&mut reg, Some(&missing), |s| s.load_snapshot_erased("o", SnapshotSelection::latest()))
      .expect("driver"),
    Err(SnapshotError::Unavailable(_))
  ));
  assert!(matches!(
    driver.drive_durable_state_store(&mut reg, Some(&missing), |s| s.get_object_erased("o")).expect("driver"),
    Err(DurableStateError::Unavailable(_))
  ));

  let direct = TempDir::new("direct-all");
  let mut journal = FileJournal::open(direct.path().join("j")).expect("open j");
  let mut snaps = LocalSnapshotStore::open(direct.path().join("s")).expect("open s");
  let mut states = FileDurableStateStore::open(direct.path().join("d")).expect("open d");
  assert_eq!(
    (journal.root_dir(), snaps.root_dir(), states.root_dir()),
    (
      fs::canonicalize(direct.path().join("j")).expect("canonical j").as_path(),
      fs::canonicalize(direct.path().join("s")).expect("canonical s").as_path(),
      fs::canonicalize(direct.path().join("d")).expect("canonical d").as_path(),
    )
  );
  let b = JournalWriteBatch::new("e".into(), vec![journal_rec("e", 1, "w", false)]).expect("batch");
  driver.drive(journal.write_messages(vec![b])).expect("driver").expect("write");
  assert_eq!(driver.drive(journal.read_highest_sequence_nr("e", 0)).expect("driver").expect("high"), 1);
  assert_eq!(
    driver.drive(journal.replay_messages(replay_req("e", 1, 1, 5))).expect("driver").expect("replay").len(),
    1
  );
  driver.drive(snaps.save_snapshot(snap_rec("e", 1, 10))).expect("driver").expect("save");
  assert!(driver
    .drive(snaps.load_snapshot("e", SnapshotSelection::latest()))
    .expect("driver")
    .expect("load")
    .is_some());
  driver.drive(states.upsert_object(state_rec("e", 1, "t"))).expect("driver").expect("upsert");
  assert_eq!(driver.drive(states.get_object("e")).expect("driver").expect("get").1, 1);
}

struct WakeBeforeWaitFuture {
  remaining_pending: usize,
  wakes_per_pending: usize,
  polls: Arc<AtomicUsize>,
  completed: bool,
}

impl Future for WakeBeforeWaitFuture {
  type Output = usize;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    assert!(!this.completed, "polled after completion");
    let count = this.polls.fetch_add(1, Ordering::SeqCst) + 1;
    if this.remaining_pending > 0 {
      this.remaining_pending -= 1;
      for _ in 0..this.wakes_per_pending {
        cx.waker().wake_by_ref();
      }
      return Poll::Pending;
    }
    this.completed = true;
    Poll::Ready(count)
  }
}

struct SelfWakingForever;

impl Future for SelfWakingForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}

#[test]
fn sync_driver_handles_immediate_wake_before_wait_coalesced_timeout_shutdown_and_no_poll_after_done() {
  for val in [0usize, 1, 42, usize::MAX] {
    assert_eq!(SyncDriver::drive_immediate(ready(val)), Some(val));
    assert_eq!(SyncDriver::drive_immediate(pending::<usize>()), None);
  }

  let driver = SyncDriver::new().with_timeout(dilated(Duration::from_secs(5)));
  for (remaining_pending, wakes_per_pending) in [(0usize, 0usize), (1, 1), (2, 4), (3, 2)] {
    let polls = Arc::new(AtomicUsize::new(0));
    let total = driver
      .drive(WakeBeforeWaitFuture { remaining_pending, wakes_per_pending, polls: Arc::clone(&polls), completed: false })
      .expect("coalesced wake-before-wait completes");
    assert_eq!((total, polls.load(Ordering::SeqCst)), (remaining_pending + 1, remaining_pending + 1));
  }

  assert_eq!(
    driver.drive_with_timeout(pending::<()>(), dilated(Duration::from_millis(15))),
    Err(DriverError::TimedOut)
  );
  assert_eq!(
    driver.drive_with_timeout(SelfWakingForever, dilated(Duration::from_millis(15))),
    Err(DriverError::TimedOut)
  );

  let shutdown = DriverShutdown::new();
  let shutdown_driver = SyncDriver::new().with_shutdown(shutdown.clone());
  assert!(!shutdown_driver.shutdown_handle().is_triggered());

  let gate = WakeGate::new();
  let journal = InMemoryJournal::new();
  journal.arm_gate(gate.clone());
  let trigger = shutdown.clone();
  let releaser = thread::spawn(move || {
    while !gate.is_parked() {
      thread::sleep(dilated(Duration::from_millis(2)));
    }
    trigger.trigger();
  });
  assert_eq!(shutdown_driver.drive(journal.read_highest_sequence_nr("orders", 0)), Err(DriverError::Shutdown));
  releaser.join().expect("join shutdown trigger");
  assert!(shutdown.is_triggered());
  assert_eq!(shutdown_driver.drive(ready(1u8)), Err(DriverError::Shutdown));
}

#[test]
fn blocking_port_future_isolates_io_off_caller_thread_and_panics_if_polled_after_done() {
  let dir = TempDir::new("blocking-isolation");
  let journal = FileJournal::open(dir.path()).expect("open journal");
  for pid in ["orders", "accounts"] {
    let mut fut = journal.read_highest_sequence_nr(pid, 0);
    let mut pinned = Pin::new(&mut fut);
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(pinned.as_mut().poll(&mut cx), Poll::Pending, "first poll must offload blocking I/O");

    let mut ready_out = None;
    for _ in 0..500 {
      if let Poll::Ready(val) = pinned.as_mut().poll(&mut cx) {
        ready_out = Some(val);
        break;
      }
      thread::sleep(dilated(Duration::from_millis(2)));
    }
    assert_eq!(ready_out, Some(Ok(0)));
    let panicked = catch_unwind(AssertUnwindSafe(|| {
      let mut cx2 = Context::from_waker(Waker::noop());
      drop(pinned.as_mut().poll(&mut cx2));
    }));
    assert!(panicked.is_err(), "polling BlockingPortFuture after completion must panic");
  }
}

#[test]
fn crash_recovery_recovers_truncated_journal_leftover_tmps_and_replay_failure_prefix() {
  let dir = TempDir::new("crash-recovery");
  let driver = SyncDriver::new().with_timeout(dilated(Duration::from_secs(5)));

  let (r1, r2a, r2b, r3) = (
    journal_rec("orders", 1, "wA", false),
    journal_rec("orders", 2, "wA", false),
    journal_rec("orders", 2, "wB", false),
    journal_rec("orders", 3, "wB", false),
  );
  let journal_dir = dir.path().join("journal");
  {
    let mut journal = FileJournal::open(&journal_dir).expect("open journal");
    let b1 = JournalWriteBatch::new("orders".into(), vec![r1.clone(), r2a.clone()]).expect("b1");
    let b2 = JournalWriteBatch::new("orders".into(), vec![r2b.clone(), r3.clone()]).expect("b2");
    driver.drive(journal.write_messages(vec![b1, b2])).expect("driver").expect("write");
  }

  let tmp_file = journal_dir.join("j_6f7264657273.log.9999.1.tmp");
  fs::write(&tmp_file, b"partial-temp-data").expect("plant tmp");
  let log_file = journal_dir.join("j_6f7264657273.log");
  let existing_log = fs::read(&log_file).expect("read existing log");
  let mut handle = OpenOptions::new().append(true).open(&log_file).expect("open log");
  handle.write_all(&existing_log[..24]).expect("append crash tail");
  drop(handle);

  {
    let mut recovered = FileJournal::open(&journal_dir).expect("recover journal");
    assert!(!tmp_file.exists(), "leftover .tmp must be removed on open");
    assert_eq!(driver.drive(recovered.read_highest_sequence_nr("orders", 0)).expect("driver").expect("high"), 3);
    let rows =
      driver.drive(recovered.replay_messages(replay_req("orders", 1, 3, 10))).expect("driver").expect("replay");
    assert_eq!(rows, vec![r1.clone(), r2a.clone(), r2b.clone(), r3.clone()]);
    driver.drive(recovered.delete_messages_to("orders", 2)).expect("driver").expect("delete");
  }
  {
    let reopened = FileJournal::open(&journal_dir).expect("reopen after delete");
    assert_eq!(driver.drive(reopened.read_highest_sequence_nr("orders", 0)).expect("driver").expect("high"), 3);
    let rows = driver.drive(reopened.replay_messages(replay_req("orders", 1, 3, 10))).expect("driver").expect("replay");
    assert_eq!(rows.iter().filter(|r| !r.deleted).cloned().collect::<Vec<_>>(), vec![r3.clone()]);
  }

  for mode in TckMode::all() {
    let corrupt_dir = TempDir::new("corrupt-prefix");
    let mut journal = FileJournal::open(corrupt_dir.path()).expect("open");
    let b1 = JournalWriteBatch::new("orders".into(), vec![r1.clone(), r2a.clone()]).expect("b1");
    let b2 = JournalWriteBatch::new("orders".into(), vec![r2b.clone(), r3.clone()]).expect("b2");
    driver.drive(journal.write_messages(vec![b1])).expect("driver").expect("write b1");
    let path = corrupt_dir.path().join("j_6f7264657273.log");
    let first_len = fs::metadata(&path).expect("meta").len() as usize;
    driver.drive(journal.write_messages(vec![b2])).expect("driver").expect("write b2");
    let mut bytes = fs::read(&path).expect("read log");
    bytes[first_len + 14] ^= 0xFF;
    fs::write(&path, bytes).expect("corrupt second frame");
    let cause = JournalTck::verify_replay_failure_prefix(
      journal,
      mode,
      replay_req("orders", 1, 3, 4),
      &[r1.clone(), r2a.clone()],
    );
    assert!(matches!(cause, JournalError::IoFailure(_)), "expected IoFailure, got {cause:?}");
  }

  let snap_dir = dir.path().join("snaps");
  {
    let mut snaps = LocalSnapshotStore::open(&snap_dir).expect("open snaps");
    driver.drive(snaps.save_snapshot(snap_rec("p1", 5, 500))).expect("driver").expect("save");
  }
  let snap_tmp = snap_dir.join("s_7031_00000000000000000006_00000000000000000600.snap.1.1.tmp");
  fs::write(&snap_tmp, b"incomplete").expect("plant snap tmp");
  let snaps = LocalSnapshotStore::open(&snap_dir).expect("reopen snaps");
  assert!(!snap_tmp.exists());
  assert_eq!(
    driver.drive(snaps.load_snapshot("p1", SnapshotSelection::latest())).expect("driver").expect("load"),
    Some(snap_rec("p1", 5, 500))
  );

  let state_dir = dir.path().join("states");
  {
    let mut states = FileDurableStateStore::open(&state_dir).expect("open states");
    driver.drive(states.upsert_object(state_rec("p1", 1, "t1"))).expect("driver").expect("rev 1");
    driver.drive(states.upsert_object(state_rec("p1", 2, "t2"))).expect("driver").expect("rev 2");
    driver.drive(states.delete_object("p1", Some(3))).expect("driver").expect("tombstone rev 3");
  }
  let state_tmp = state_dir.join("d_7031.state.1.1.tmp");
  fs::write(&state_tmp, b"incomplete").expect("plant state tmp");
  {
    let mut states = FileDurableStateStore::open(&state_dir).expect("reopen states");
    assert!(!state_tmp.exists());
    assert_eq!(driver.drive(states.get_object("p1")).expect("driver").expect("get"), (None, 3));
    assert_eq!(
      driver.drive(states.upsert_object(state_rec("p1", 1, "stale"))).expect("driver"),
      Err(DurableStateError::RevisionConflict { expected: 4, actual: 1 })
    );
    driver.drive(states.upsert_object(state_rec("p1", 4, "t4"))).expect("driver").expect("rev 4");
  }
  let states = FileDurableStateStore::open(&state_dir).expect("reopen states after rev 4");
  assert_eq!(driver.drive(states.get_object("p1")).expect("driver").expect("get"), (Some(state_rec("p1", 4, "t4")), 4));
}
