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

use std::{
  env,
  fs::{self, File, OpenOptions},
  io::{self, ErrorKind, Write},
  path::{Path, PathBuf},
  process, slice,
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    mpsc, Arc,
  },
  thread,
  time::Duration,
};

use fraktor_persistence_kernel::replay::{collect_replay, ReplayResult};
use fraktor_persistence_port::{
  durable_state::{DurableStateRecord, DurableStateStorePort},
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch},
  snapshot::{SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PortFuture,
};
use fraktor_persistence_testkit::{
  dilated,
  tck::{drive_port_future, file_dispatcher},
};

use super::{encode_batch_frame, encode_high_water, FileJournal, OwnedRead};
use crate::storage::{
  atomic_io::{ensure_dir_durable, sync_dir},
  FileDurableStateStore, LocalSnapshotStore,
};

static NEXT_TEST_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let id = NEXT_TEST_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-fj-unit-{prefix}-{}-{id}", process::id()));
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

struct TestDriver(Duration);

impl TestDriver {
  fn drive<F: PortFuture>(&self, future: F) -> Result<F::Output, ()> {
    drive_port_future(future, self.0).ok_or(())
  }
}

fn driver() -> TestDriver {
  TestDriver(dilated(Duration::from_secs(5)))
}

fn record(pid: &str, seq: u64) -> JournalRecord {
  JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    payload: vec![seq as u8, 0xCC, 0xDD],
    serializer_id: 1,
    manifest: "evt".into(),
    adapter_manifest: format!("adp-{seq}"),
    writer_uuid: "w1".into(),
    timestamp_millis: seq * 100,
    tags: vec!["tag".into()],
    deleted: false,
  }
}

fn replay_all(journal: &FileJournal, pid: &str) -> ReplayResult {
  driver().drive(collect_replay(journal, pid, 1, u64::MAX, u64::MAX)).expect("driver")
}

#[test]
fn failed_append_rolls_back_partial_write_and_allows_subsequent_append() {
  let dir = TempDir::new("rollback-partial");
  let drv = driver();
  let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open journal");
  let r1 = record("orders", 1);
  let r2_failed = record("orders", 2);
  let r3 = record("orders", 3);

  let b1 = JournalWriteBatch::new("orders".into(), vec![r1.clone()]).expect("b1");
  drv.drive(journal.write_messages(vec![b1])).expect("driver").expect("write b1");

  let log_path = journal.core.log_path("orders");
  let before_bytes = fs::read(&log_path).expect("read log before failure");
  let frame2 = encode_batch_frame(&[r2_failed]).expect("encode frame2");
  let partial_len = frame2.len() / 2;

  let err = journal
    .core
    .append_log_frame_with(
      "orders",
      &frame2,
      |file, bytes| {
        file.write_all(&bytes[..partial_len])?;
        Err(io::Error::new(ErrorKind::WriteZero, "simulated mid-write failure"))
      },
      sync_dir,
    )
    .expect_err("mid-write failure must return error");
  assert_eq!(err.kind(), ErrorKind::WriteZero);
  assert_eq!(fs::read(&log_path).expect("read log after rollback"), before_bytes);

  let b3 = JournalWriteBatch::new("orders".into(), vec![r3.clone()]).expect("b3");
  drv.drive(journal.write_messages(vec![b3])).expect("driver").expect("write b3");

  let live_rows = replay_all(&journal, "orders").expect("replay live");
  assert_eq!(live_rows, vec![r1.clone(), r3.clone()]);
  drop(journal);

  let reopened =
    FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("reopen after rolled-back append");
  assert_eq!(drv.drive(reopened.read_highest_sequence_nr("orders", 0)).expect("driver").expect("highest"), 3);
  let reopened_rows = replay_all(&reopened, "orders").expect("replay reopened");
  assert_eq!(reopened_rows, vec![r1, r3]);
}

#[test]
fn failed_sync_rolls_back_unacknowledged_frame_and_allows_subsequent_append() {
  let dir = TempDir::new("rollback-sync");
  let drv = driver();
  let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open journal");
  let r1 = record("orders", 1);
  let r2_failed = record("orders", 2);
  let r3 = record("orders", 3);

  let b1 = JournalWriteBatch::new("orders".into(), vec![r1.clone()]).expect("b1");
  drv.drive(journal.write_messages(vec![b1])).expect("driver").expect("write b1");

  let log_path = journal.core.log_path("orders");
  let before_len = fs::metadata(&log_path).expect("meta").len();
  let frame2 = encode_batch_frame(&[r2_failed]).expect("encode frame2");

  let err = journal
    .core
    .append_log_frame_with(
      "orders",
      &frame2,
      |file, bytes| {
        file.write_all(bytes)?;
        Err(io::Error::other("simulated sync_all failure"))
      },
      sync_dir,
    )
    .expect_err("sync failure must return error");
  assert_eq!(err.kind(), ErrorKind::Other);
  assert_eq!(fs::metadata(&log_path).expect("meta after rollback").len(), before_len);

  let b3 = JournalWriteBatch::new("orders".into(), vec![r3.clone()]).expect("b3");
  drv.drive(journal.write_messages(vec![b3])).expect("driver").expect("write b3");

  let rows = replay_all(&journal, "orders").expect("replay");
  assert_eq!(rows, vec![r1, r3]);
}

#[test]
fn pending_truncate_repairs_unrolled_tail_before_next_append() {
  let dir = TempDir::new("pending-truncate");
  let drv = driver();
  let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open journal");
  let r1 = record("orders", 1);
  let r2 = record("orders", 2);

  let b1 = JournalWriteBatch::new("orders".into(), vec![r1.clone()]).expect("b1");
  drv.drive(journal.write_messages(vec![b1])).expect("driver").expect("write b1");

  let log_path = journal.core.log_path("orders");
  let prev_len = fs::metadata(&log_path).expect("meta").len();
  let mut handle = OpenOptions::new().append(true).open(&log_path).expect("open log");
  handle.write_all(b"FJ01\x40\x00\x00\x00torn").expect("plant torn tail");
  drop(handle);
  journal.core.record_pending_truncate("orders", prev_len);

  let b2 = JournalWriteBatch::new("orders".into(), vec![r2.clone()]).expect("b2");
  drv.drive(journal.write_messages(vec![b2])).expect("driver").expect("write b2 after repair");

  let rows = replay_all(&journal, "orders").expect("replay");
  assert_eq!(rows, vec![r1, r2]);
}

#[test]
fn open_fails_closed_without_truncating_on_mid_log_payload_or_magic_corruption() {
  for corrupt_magic in [false, true] {
    let dir = TempDir::new(if corrupt_magic { "mid-magic" } else { "mid-payload" });
    let drv = driver();
    let r1 = record("orders", 1);
    let r2 = record("orders", 2);
    let r3 = record("orders", 3);
    let log_path = {
      let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open journal");
      let b1 = JournalWriteBatch::new("orders".into(), vec![r1]).expect("b1");
      let b2 = JournalWriteBatch::new("orders".into(), vec![r2]).expect("b2");
      let b3 = JournalWriteBatch::new("orders".into(), vec![r3]).expect("b3");
      drv.drive(journal.write_messages(vec![b1])).expect("driver").expect("write b1");
      let path = journal.core.log_path("orders");
      let f1_end = fs::metadata(&path).expect("f1 meta").len() as usize;
      drv.drive(journal.write_messages(vec![b2, b3])).expect("driver").expect("write b2 b3");
      let mut bytes = fs::read(&path).expect("read log");
      let flip_idx = if corrupt_magic { f1_end } else { f1_end + 14 };
      bytes[flip_idx] ^= 0xFF;
      fs::write(&path, &bytes).expect("write corrupted log");
      path
    };

    let corrupted_bytes = fs::read(&log_path).expect("read corrupted bytes");
    let err = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher())
      .err()
      .expect("mid-log corruption must fail open");
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert_eq!(
      fs::read(&log_path).expect("read log after failed open"),
      corrupted_bytes,
      "mid-log corruption must never truncate valid suffix records"
    );
  }
}

#[test]
fn open_fails_closed_without_truncating_when_torn_frame_precedes_valid_suffix() {
  for (torn_len, payload_len) in [(1usize, 3usize), (2, 3), (6, 3), (17, 3), (20, 3), (24, 512)] {
    let dir = TempDir::new("torn-before-valid");
    let drv = driver();
    let r1 = record("orders", 1);
    let mut r2 = record("orders", 2);
    r2.payload = vec![0xAB; payload_len];
    let r3 = record("orders", 3);
    let log_path = {
      let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open journal");
      let b1 = JournalWriteBatch::new("orders".into(), vec![r1]).expect("b1");
      drv.drive(journal.write_messages(vec![b1])).expect("driver").expect("write b1");
      journal.core.log_path("orders")
    };

    let frame2 = encode_batch_frame(&[r2]).expect("encode frame2");
    let frame3 = encode_batch_frame(&[r3]).expect("encode frame3");
    let mut handle = OpenOptions::new().append(true).open(&log_path).expect("open log");
    handle.write_all(&frame2[..torn_len]).expect("append torn frame");
    handle.write_all(&frame3).expect("append valid suffix frame");
    drop(handle);

    let before_open = fs::read(&log_path).expect("read log before open");
    let err = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher())
      .err()
      .expect("torn frame followed by valid suffix must fail open");
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert_eq!(
      fs::read(&log_path).expect("read log after failed open"),
      before_open,
      "torn frame before valid suffix must not truncate the valid suffix"
    );
  }
}

#[test]
fn open_recovers_genuine_truncated_eof_crash_tails_at_header_and_payload() {
  let r1 = record("orders", 1);
  let r2 = record("orders", 2);
  let frame2 = encode_batch_frame(&[r2]).expect("encode frame2");

  for tail_len in [1usize, 2, 6, 12, 17, 18, frame2.len() / 2, frame2.len() - 1] {
    let dir = TempDir::new("eof-tail");
    let drv = driver();
    let (log_path, valid_bytes) = {
      let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open journal");
      let b1 = JournalWriteBatch::new("orders".into(), vec![r1.clone()]).expect("b1");
      drv.drive(journal.write_messages(vec![b1])).expect("driver").expect("write b1");
      let path = journal.core.log_path("orders");
      let valid = fs::read(&path).expect("read valid log");
      (path, valid)
    };

    let mut handle = OpenOptions::new().append(true).open(&log_path).expect("open log");
    handle.write_all(&frame2[..tail_len]).expect("append truncated EOF tail");
    drop(handle);

    let recovered =
      FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("truncated EOF tail must recover");
    assert_eq!(fs::read(&log_path).expect("read recovered log"), valid_bytes);
    let rows = replay_all(&recovered, "orders").expect("replay");
    assert_eq!(rows, vec![r1.clone()]);
  }
}

#[test]
fn open_recovers_truncated_batch_whose_payload_contains_encoded_journal_frames() {
  let r1 = record("orders", 1);
  let embedded_hw = encode_high_water("orders", 99).expect("encode high-water");
  let embedded_batch = encode_batch_frame(&[record("orders", 99)]).expect("encode batch");
  let mut embedded_combined = Vec::new();
  embedded_combined.extend_from_slice(&embedded_hw);
  embedded_combined.extend_from_slice(&[0x00; 300]);
  embedded_combined.extend_from_slice(&[0xAB; 300]);
  embedded_combined.extend_from_slice(&embedded_batch);

  for (label, embedded_payload) in
    [("embedded-hw", embedded_hw), ("embedded-batch", embedded_batch), ("embedded-combined", embedded_combined)]
  {
    let mut r2 = record("orders", 2);
    r2.payload = embedded_payload;
    let frame2 = encode_batch_frame(slice::from_ref(&r2)).expect("encode frame2");
    let cut_points = [frame2.len() / 2, frame2.len().saturating_sub(46), frame2.len() - 10, frame2.len() - 1];

    for cut in cut_points {
      let dir = TempDir::new(label);
      let drv = driver();
      let (log_path, valid_bytes) = {
        let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open journal");
        let b1 = JournalWriteBatch::new("orders".into(), vec![r1.clone()]).expect("b1");
        drv.drive(journal.write_messages(vec![b1])).expect("driver").expect("write b1");
        let path = journal.core.log_path("orders");
        let valid = fs::read(&path).expect("read valid log");
        (path, valid)
      };

      let mut handle = OpenOptions::new().append(true).open(&log_path).expect("open log");
      handle.write_all(&frame2[..cut]).expect("append truncated batch with embedded frame payload");
      drop(handle);

      let recovered = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher())
        .expect("incomplete batch with embedded frame must recover");
      assert_eq!(fs::read(&log_path).expect("read recovered log"), valid_bytes);
      assert_eq!(drv.drive(recovered.read_highest_sequence_nr("orders", 0)).expect("driver").expect("highest"), 1);
      let rows = replay_all(&recovered, "orders").expect("replay");
      assert_eq!(rows, vec![r1.clone()]);

      let b2 = JournalWriteBatch::new("orders".into(), vec![r2.clone()]).expect("b2");
      drv.drive(recovered.write_messages(vec![b2])).expect("driver").expect("write full embedded batch");
      drop(recovered);

      let reopened =
        FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("reopen after full embedded batch");
      let reopened_rows = replay_all(&reopened, "orders").expect("replay reopened");
      assert_eq!(reopened_rows, vec![r1.clone(), r2.clone()]);
    }
  }
}

#[test]
fn open_fails_closed_without_truncating_on_corrupted_complete_final_frame() {
  let dir = TempDir::new("corrupt-final");
  let drv = driver();
  let r1 = record("orders", 1);
  let r2 = record("orders", 2);
  let log_path = {
    let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open journal");
    let b1 = JournalWriteBatch::new("orders".into(), vec![r1]).expect("b1");
    let b2 = JournalWriteBatch::new("orders".into(), vec![r2]).expect("b2");
    drv.drive(journal.write_messages(vec![b1, b2])).expect("driver").expect("write b1 b2");
    let path = journal.core.log_path("orders");
    let mut bytes = fs::read(&path).expect("read log");
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    fs::write(&path, &bytes).expect("corrupt final frame");
    path
  };

  let corrupted_bytes = fs::read(&log_path).expect("read corrupted log");
  let err = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher())
    .err()
    .expect("corrupted complete final frame must fail open");
  assert_eq!(err.kind(), ErrorKind::InvalidData);
  assert_eq!(fs::read(&log_path).expect("read after failed open"), corrupted_bytes);
}

#[test]
fn root_lock_rejects_competing_open_preserves_active_tmp_and_releases_on_drop() {
  let root = TempDir::new("root-lock");
  let j_dir = root.path().join("nested").join("journal");
  let s_dir = root.path().join("nested").join("snaps");
  let d_dir = root.path().join("nested").join("state");

  {
    let _j1 = FileJournal::open(&j_dir, file_dispatcher(), file_dispatcher()).expect("open journal 1");
    let active_tmp = j_dir.join("j_active.log.1.1.tmp");
    fs::write(&active_tmp, b"in-progress").expect("write active tmp");
    let err =
      FileJournal::open(&j_dir, file_dispatcher(), file_dispatcher()).err().expect("competing journal open must fail");
    assert_eq!(err.kind(), ErrorKind::WouldBlock);
    assert!(active_tmp.exists(), "rejected competing open must not remove active .tmp");

    let _s1 = LocalSnapshotStore::open(&s_dir, file_dispatcher()).expect("open snap 1");
    let s_err = LocalSnapshotStore::open(&s_dir, file_dispatcher()).err().expect("competing snap open must fail");
    assert_eq!(s_err.kind(), ErrorKind::WouldBlock);

    let _d1 = FileDurableStateStore::open(&d_dir, file_dispatcher()).expect("open durable 1");
    let d_err = FileDurableStateStore::open(&d_dir, file_dispatcher()).err().expect("competing durable open must fail");
    assert_eq!(d_err.kind(), ErrorKind::WouldBlock);
  }

  let _j2 = FileJournal::open(&j_dir, file_dispatcher(), file_dispatcher()).expect("reopen journal after drop");
  let _s2 = LocalSnapshotStore::open(&s_dir, file_dispatcher()).expect("reopen snap after drop");
  let _d2 = FileDurableStateStore::open(&d_dir, file_dispatcher()).expect("reopen durable after drop");
}

#[test]
fn ensure_dir_durable_creates_and_syncs_missing_nested_ancestors() {
  let root = TempDir::new("durable-dir");
  let deep = root.path().join("a").join("b").join("c");
  assert!(!deep.exists());
  ensure_dir_durable(&deep).expect("create nested dirs durably");
  assert!(deep.is_dir());
  ensure_dir_durable(&deep).expect("idempotent on existing dir");
}

struct CwdGuard(PathBuf);

impl CwdGuard {
  fn capture() -> Self {
    Self(env::current_dir().expect("capture current dir"))
  }
}

impl Drop for CwdGuard {
  fn drop(&mut self) {
    env::set_current_dir(&self.0).ok();
  }
}

fn write_and_sync(file: &mut File, bytes: &[u8]) -> io::Result<()> {
  file.write_all(bytes)?;
  file.sync_all()
}

#[test]
fn failed_first_append_preserves_dir_sync_until_sync_succeeds() {
  let dir = TempDir::new("first-append-dir-sync");
  let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open journal");
  let (r1, r2) = (record("orders", 1), record("orders", 2));
  let (frame1, frame2) =
    (encode_batch_frame(slice::from_ref(&r1)).expect("f1"), encode_batch_frame(slice::from_ref(&r2)).expect("f2"));
  let log_path = journal.core.log_path("orders");
  let sync_calls = AtomicUsize::new(0);

  let err = journal
    .core
    .append_log_frame_with(
      "orders",
      &frame1,
      |file, bytes| {
        file.write_all(&bytes[..bytes.len() / 2])?;
        Err(io::Error::new(ErrorKind::WriteZero, "simulated first persist failure"))
      },
      |_| {
        sync_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
      },
    )
    .expect_err("first persist failure must return error");
  assert_eq!((err.kind(), sync_calls.load(Ordering::Relaxed)), (ErrorKind::WriteZero, 0));
  assert!(!log_path.exists(), "newly created log must be removed on rollback");
  assert!(journal.core.pending_dir_sync_gen("orders").is_some());

  fs::write(&log_path, b"").expect("simulate surviving empty log file");
  let err = journal
    .core
    .append_log_frame_with("orders", &frame1, write_and_sync, |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated sync_dir failure"))
    })
    .expect_err("retry must not acknowledge when sync_dir fails");
  assert_eq!((err.kind(), sync_calls.load(Ordering::Relaxed)), (ErrorKind::Other, 1));
  assert_eq!(fs::metadata(&log_path).expect("meta").len(), 0);
  assert!(journal.core.pending_dir_sync_gen("orders").is_some());

  journal
    .core
    .append_log_frame_with("orders", &frame1, write_and_sync, |root| {
      assert_eq!(root, journal.root_dir());
      sync_calls.fetch_add(1, Ordering::Relaxed);
      sync_dir(root)
    })
    .expect("retry succeeds once sync_dir succeeds");
  assert_eq!(sync_calls.load(Ordering::Relaxed), 2);
  assert!(journal.core.pending_dir_sync_gen("orders").is_none());

  journal
    .core
    .append_log_frame_with("orders", &frame2, write_and_sync, |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Ok(())
    })
    .expect("subsequent append succeeds without redundant dir sync");
  assert_eq!(sync_calls.load(Ordering::Relaxed), 2);
  drop(journal);

  let reopened = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("reopen journal");
  let rows = replay_all(&reopened, "orders").expect("replay");
  assert_eq!(rows, vec![r1, r2]);
}

#[test]
fn failed_first_dir_sync_removes_new_file_and_requires_sync_on_retry() {
  let dir = TempDir::new("first-dir-sync-fail");
  let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open journal");
  let r1 = record("payments", 1);
  let frame1 = encode_batch_frame(slice::from_ref(&r1)).expect("f1");
  let log_path = journal.core.log_path("payments");
  let sync_calls = AtomicUsize::new(0);

  let err = journal
    .core
    .append_log_frame_with("payments", &frame1, write_and_sync, |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated initial sync_dir failure"))
    })
    .expect_err("initial sync_dir failure must return error");
  assert_eq!((err.kind(), sync_calls.load(Ordering::Relaxed)), (ErrorKind::Other, 1));
  assert!(!log_path.exists(), "newly created log must be removed when initial sync_dir fails");
  assert!(journal.core.pending_dir_sync_gen("payments").is_some());

  journal
    .core
    .append_log_frame_with("payments", &frame1, write_and_sync, |root| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      sync_dir(root)
    })
    .expect("retry succeeds once sync_dir succeeds");
  assert_eq!(sync_calls.load(Ordering::Relaxed), 2);
  assert!(journal.core.pending_dir_sync_gen("payments").is_none());
  drop(journal);

  let reopened = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("reopen journal");
  let rows = replay_all(&reopened, "payments").expect("replay");
  assert_eq!(rows, vec![r1]);
}

#[test]
fn failed_rewrite_dir_sync_preserves_pending_sync_until_next_append_succeeds() {
  let dir = TempDir::new("rewrite-dir-sync");
  let drv = driver();
  let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open journal");
  let (r1, r2, r3) = (record("orders", 1), record("orders", 2), record("orders", 3));
  let b1 = JournalWriteBatch::new("orders".into(), vec![r1]).expect("b1");
  drv.drive(journal.write_messages(vec![b1])).expect("driver").expect("write b1");
  assert!(journal.core.pending_dir_sync_gen("orders").is_none());

  let sync_calls = AtomicUsize::new(0);
  let err = journal
    .core
    .exec_delete_with("orders", 1, |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated rewrite sync_dir failure"))
    })
    .expect_err("rewrite must fail when sync_dir fails");
  assert!(matches!(err, JournalError::IoFailure(_)));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 1);
  assert!(journal.core.pending_dir_sync_gen("orders").is_some());

  let read = OwnedRead { pid: "orders".into(), from: 1, to: 100, max: 100 };
  let replay_err = journal
    .core
    .exec_replay_with(&read, Box::new(|event| panic!("unexpected {event:?}")), |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated replay sync_dir failure"))
    })
    .expect_err("replay must fail while rewrite dir sync is pending");
  assert!(matches!(replay_err, JournalError::IoFailure(_)));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 2);
  assert!(journal.core.pending_dir_sync_gen("orders").is_some());

  let frame2 = encode_batch_frame(slice::from_ref(&r2)).expect("f2");
  let frame3 = encode_batch_frame(slice::from_ref(&r3)).expect("f3");
  let log_path = journal.core.log_path("orders");
  let before_len = fs::metadata(&log_path).expect("meta").len();

  let append_err = journal
    .core
    .append_log_frame_with("orders", &frame2, write_and_sync, |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated append sync_dir failure"))
    })
    .expect_err("subsequent append must fail when pending rewrite dir sync fails");
  assert_eq!((append_err.kind(), sync_calls.load(Ordering::Relaxed)), (ErrorKind::Other, 3));
  assert_eq!(fs::metadata(&log_path).expect("meta after rollback").len(), before_len);
  assert!(journal.core.pending_dir_sync_gen("orders").is_some());

  journal
    .core
    .append_log_frame_with("orders", &frame2, write_and_sync, |root| {
      assert_eq!(root, journal.root_dir());
      sync_calls.fetch_add(1, Ordering::Relaxed);
      sync_dir(root)
    })
    .expect("append succeeds once pending dir sync succeeds");
  assert_eq!(sync_calls.load(Ordering::Relaxed), 4);
  assert!(journal.core.pending_dir_sync_gen("orders").is_none());

  journal
    .core
    .append_log_frame_with("orders", &frame3, write_and_sync, |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Ok(())
    })
    .expect("next append skips redundant dir sync");
  assert_eq!(sync_calls.load(Ordering::Relaxed), 4);
  drop(journal);

  let reopened = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("reopen journal");
  let rows = replay_all(&reopened, "orders").expect("replay");
  assert_eq!(rows, [r2, r3]);
}

#[test]
fn relative_root_anchors_all_storage_plugins_to_canonical_locked_directory() {
  let dir_a = TempDir::new("rel-anchor-a");
  let dir_b = TempDir::new("rel-anchor-b");
  let _cwd = CwdGuard::capture();
  let drv = driver();

  env::set_current_dir(dir_a.path()).expect("chdir to dir_a");
  let journal =
    FileJournal::open(Path::new("journal"), file_dispatcher(), file_dispatcher()).expect("open relative journal");
  let snaps =
    LocalSnapshotStore::open(Path::new("snapshots"), file_dispatcher()).expect("open relative snapshot store");
  let states =
    FileDurableStateStore::open(Path::new("durable"), file_dispatcher()).expect("open relative durable store");

  let expected_j = fs::canonicalize(dir_a.path().join("journal")).expect("canonical j");
  let expected_s = fs::canonicalize(dir_a.path().join("snapshots")).expect("canonical s");
  let expected_d = fs::canonicalize(dir_a.path().join("durable")).expect("canonical d");
  assert!(journal.root_dir().is_absolute() && journal.root_dir() == expected_j);
  assert!(snaps.root_dir().is_absolute() && snaps.root_dir() == expected_s);
  assert!(states.root_dir().is_absolute() && states.root_dir() == expected_d);

  env::set_current_dir(dir_b.path()).expect("chdir to dir_b");

  let r1 = record("anchored", 1);
  let batch = JournalWriteBatch::new("anchored".into(), vec![r1.clone()]).expect("batch");
  drv.drive(journal.write_messages(vec![batch])).expect("driver").expect("write journal");
  assert_eq!(replay_all(&journal, "anchored").expect("replay"), vec![r1.clone()]);

  let snap = SnapshotRecord {
    persistence_id: "anchored".into(),
    sequence_nr: 1,
    timestamp_millis: 42,
    payload: vec![1, 2, 3],
    serializer_id: 7,
    manifest: "snap".into(),
  };
  drv.drive(snaps.save_snapshot(snap.clone())).expect("driver").expect("save snap");
  assert_eq!(
    drv.drive(snaps.load_snapshot("anchored", SnapshotSelection::latest())).expect("driver").expect("load snap"),
    Some(snap.clone())
  );

  let state = DurableStateRecord {
    persistence_id: "anchored".into(),
    revision: 1,
    payload: vec![9, 8],
    serializer_id: 3,
    manifest: "state".into(),
    tag: "t1".into(),
    timestamp_millis: 99,
  };
  drv.drive(states.upsert_object(state.clone())).expect("driver").expect("upsert state");
  assert_eq!(drv.drive(states.get_object("anchored")).expect("driver").expect("get state"), (Some(state.clone()), 1));

  assert!(!dir_b.path().join("journal").exists(), "journal I/O must not leak into new cwd");
  assert!(!dir_b.path().join("snapshots").exists(), "snapshot I/O must not leak into new cwd");
  assert!(!dir_b.path().join("durable").exists(), "durable state I/O must not leak into new cwd");

  drop((journal, snaps, states));
  let reopened_j =
    FileJournal::open(&expected_j, file_dispatcher(), file_dispatcher()).expect("reopen journal from canonical dir_a");
  let reopened_s = LocalSnapshotStore::open(&expected_s, file_dispatcher()).expect("reopen snaps from canonical dir_a");
  let reopened_d =
    FileDurableStateStore::open(&expected_d, file_dispatcher()).expect("reopen states from canonical dir_a");
  assert_eq!(replay_all(&reopened_j, "anchored").expect("replay"), vec![r1]);
  assert_eq!(
    drv.drive(reopened_s.load_snapshot("anchored", SnapshotSelection::latest())).expect("driver").expect("load"),
    Some(snap)
  );
  assert_eq!(drv.drive(reopened_d.get_object("anchored")).expect("driver").expect("get"), (Some(state), 1));
}

#[test]
fn reads_run_in_parallel_with_blocked_write_while_writes_and_deletes_serialize() {
  let dir = TempDir::new("parallel-reads");
  let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open");
  let drv = driver();
  let seed_batch = JournalWriteBatch::new("other".into(), vec![record("other", 1)]).expect("batch");
  assert_eq!(drv.drive(journal.write_messages(vec![seed_batch])).expect("driver"), Ok(vec![Ok(())]));

  let hasty = TestDriver(dilated(Duration::from_millis(50)));
  let (started_tx, started_rx) = mpsc::channel::<()>();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  journal.writes.execute(Box::new(move || {
    started_tx.send(()).ok();
    release_rx.recv().expect("released");
  }));
  started_rx.recv().expect("line of writes blocked");

  // A write for PID A waits behind the task that holds the line of writes.
  let blocked_write = JournalWriteBatch::new("late".into(), vec![record("late", 1)]).expect("batch");
  assert_eq!(hasty.drive(journal.write_messages(vec![blocked_write])), Err(()));

  // While PID A's write is blocked, replay and read_highest_sequence_nr for PID B complete immediately.
  assert_eq!(hasty.drive(journal.read_highest_sequence_nr("other", 0)).expect("parallel highest"), Ok(1));
  let replayed = replay_all(&journal, "other").expect("parallel replay");
  assert_eq!(replayed.len(), 1);
  assert_eq!(replayed[0].sequence_nr, 1);
  assert_eq!(hasty.drive(journal.read_highest_sequence_nr("late", 0)).expect("parallel highest late"), Ok(0));

  // A delete still waits in the line of writes behind the blocked write.
  assert_eq!(hasty.drive(journal.delete_messages_to("other", 1)), Err(()));

  // Once unblocked, the queued write and delete complete in order.
  release_tx.send(()).expect("unblock the writes");
  // Wait for queued write + delete to drain by submitting a barrier on the line of writes.
  let (drained_tx, drained_rx) = mpsc::channel::<()>();
  journal.writes.execute(Box::new(move || {
    drained_tx.send(()).ok();
  }));
  drained_rx.recv().expect("writes drained");
  assert_eq!(drv.drive(journal.read_highest_sequence_nr("late", 0)).expect("driver"), Ok(1));
  assert!(replay_all(&journal, "other").expect("replay after delete").is_empty());
}

#[test]
fn replay_next_to_in_flight_and_rolled_back_append_never_returns_partial_record() {
  let dir = TempDir::new("partial-append-race");
  let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open");
  let drv = driver();
  let r1 = record("race", 1);
  let b1 = JournalWriteBatch::new("race".into(), vec![r1.clone()]).expect("batch");
  assert_eq!(drv.drive(journal.write_messages(vec![b1])).expect("driver"), Ok(vec![Ok(())]));

  let frame2 = encode_batch_frame(&[record("race", 2)]).expect("encode frame 2");
  assert!(frame2.len() > 8);
  let (partial_written_tx, partial_written_rx) = mpsc::channel::<()>();
  let (allow_fail_tx, allow_fail_rx) = mpsc::channel::<()>();
  let core = Arc::clone(&journal.core);
  let writer = thread::spawn(move || {
    core.append_log_frame_with(
      "race",
      &frame2,
      |file, bytes| {
        let half = bytes.len() / 2;
        file.write_all(&bytes[..half])?;
        file.flush()?;
        partial_written_tx.send(()).ok();
        allow_fail_rx.recv().expect("allow fail");
        Err(io::Error::new(ErrorKind::BrokenPipe, "simulated partial append failure"))
      },
      sync_dir,
    )
  });

  partial_written_rx.recv().expect("partial bytes on disk");
  // Concurrent replay while half of frame 2 is on disk must only see committed record 1.
  let during_partial = replay_all(&journal, "race").expect("replay during partial append");
  assert_eq!(during_partial, vec![r1.clone()]);

  allow_fail_tx.send(()).expect("trigger rollback");
  assert!(writer.join().expect("writer join").is_err());

  // After rollback, replay still sees only committed record 1.
  let after_rollback = replay_all(&journal, "race").expect("replay after rollback");
  assert_eq!(after_rollback, vec![r1]);
}

#[test]
fn concurrent_replay_cannot_cause_first_write_to_skip_dir_sync() {
  let dir = TempDir::new("replay-cannot-skip-dir-sync");
  let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open");
  let r1 = record("fresh", 1);
  let frame1 = encode_batch_frame(slice::from_ref(&r1)).expect("frame 1");

  let (entered_persist_tx, entered_persist_rx) = mpsc::channel::<()>();
  let (resume_persist_tx, resume_persist_rx) = mpsc::channel::<()>();
  let write_sync_calls = Arc::new(AtomicUsize::new(0));
  let write_sync_calls_bg = Arc::clone(&write_sync_calls);
  let core = Arc::clone(&journal.core);
  let writer = thread::spawn(move || {
    core.append_log_frame_with(
      "fresh",
      &frame1,
      |file, bytes| {
        entered_persist_tx.send(()).ok();
        resume_persist_rx.recv().expect("resume");
        file.write_all(bytes)?;
        file.sync_all()
      },
      |root| {
        write_sync_calls_bg.fetch_add(1, Ordering::Relaxed);
        sync_dir(root)
      },
    )
  });

  entered_persist_rx.recv().expect("writer paused inside persist");
  let read = OwnedRead { pid: "fresh".into(), from: 1, to: u64::MAX, max: u64::MAX };
  journal
    .core
    .exec_replay_with(&read, Box::new(|event| panic!("unexpected {event:?}")), sync_dir)
    .expect("concurrent replay");

  resume_persist_tx.send(()).expect("resume writer");
  writer.join().expect("writer join").expect("first write succeeds");
  assert_eq!(
    write_sync_calls.load(Ordering::Relaxed),
    1,
    "writer must still run its own directory sync after creating a new journal file"
  );
  assert!(journal.core.pending_dir_sync_gen("fresh").is_none());
}

#[test]
fn replay_does_not_spin_after_delete_fails_post_rename_dir_sync() {
  let dir = TempDir::new("replay-after-failed-delete-sync");
  let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open");
  let drv = driver();
  let batch =
    JournalWriteBatch::new("orders".into(), vec![record("orders", 1), record("orders", 2), record("orders", 3)])
      .expect("batch");
  drv.drive(journal.write_messages(vec![batch])).expect("driver").expect("write");

  // Delete succeeds its atomic rename (shrinking the log file) but fails sync_dir.
  let err = journal
    .core
    .exec_delete_with("orders", 2, |_| Err(io::Error::other("simulated post-rename sync_dir failure")))
    .expect_err("delete must fail when sync_dir fails");
  assert!(matches!(err, JournalError::IoFailure(_)));
  assert!(journal.core.pending_dir_sync_gen("orders").is_some());

  // Subsequent replay must flush sync_dir and finish immediately with [event 3] (no spin).
  let replayed = replay_all(&journal, "orders").expect("replay completes after failed delete sync");
  let seqs: Vec<u64> = replayed.iter().map(|r| r.sequence_nr).collect();
  assert_eq!(seqs, vec![3]);
  assert!(journal.core.pending_dir_sync_gen("orders").is_none());
}

#[test]
fn delete_messages_to_removes_events_and_payloads_from_disk_while_keeping_highest() {
  let dir = TempDir::new("erase-deleted");
  let journal = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("open");
  let drv = driver();
  let rows: Vec<_> = (1..=10)
    .map(|seq| {
      let mut r = record("erase", seq);
      if seq <= 6 {
        r.payload = format!("SECRET-ERASE-ME-{seq}").into_bytes();
      } else {
        r.payload = format!("KEEP-EVENT-{seq}").into_bytes();
      }
      r
    })
    .collect();
  let batch = JournalWriteBatch::new("erase".into(), rows).expect("batch");
  assert_eq!(drv.drive(journal.write_messages(vec![batch])).expect("driver"), Ok(vec![Ok(())]));
  assert_eq!(drv.drive(journal.delete_messages_to("erase", 6)).expect("driver"), Ok(()));

  let raw_bytes = fs::read(journal.core.log_path("erase")).expect("read journal log file");
  assert!(
    !raw_bytes.windows(b"SECRET-ERASE-ME".len()).any(|w| w == b"SECRET-ERASE-ME"),
    "deleted event payloads must be removed from the FileJournal log file"
  );
  assert!(
    raw_bytes.windows(b"KEEP-EVENT-7".len()).any(|w| w == b"KEEP-EVENT-7"),
    "surviving event payloads must remain in the FileJournal log file"
  );

  let replayed = replay_all(&journal, "erase").expect("replay");
  let seqs: Vec<u64> = replayed.iter().map(|r| r.sequence_nr).collect();
  assert_eq!(seqs, vec![7, 8, 9, 10]);
  assert_eq!(drv.drive(journal.read_highest_sequence_nr("erase", 0)).expect("driver"), Ok(10));

  drop(journal);
  let reopened = FileJournal::open(dir.path(), file_dispatcher(), file_dispatcher()).expect("reopen");
  assert_eq!(drv.drive(reopened.read_highest_sequence_nr("erase", 0)).expect("driver"), Ok(10));
  let reopened_seqs: Vec<u64> = replay_all(&reopened, "erase").expect("replay").iter().map(|r| r.sequence_nr).collect();
  assert_eq!(reopened_seqs, vec![7, 8, 9, 10]);
}
