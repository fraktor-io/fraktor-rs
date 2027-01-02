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
  env, fs, io,
  num::NonZeroUsize,
  panic::panic_any,
  path::{Path, PathBuf},
  process,
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::serialization::setup::{SerializationSetup, SerializerDetails};
use fraktor_actor_kernel::kernel::serialization::{
  DeserializeContext, SerializableType, SerializationError, SerializationExtension, Serializer, SerializerId,
};
use fraktor_persistence_port::{
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PortFuture,
};
use fraktor_persistence_tck::{drive_port_future, file_dispatcher};
use fraktor_persistence_testkit::dilated;

use super::{deserialize, write_to_log, LocalSnapshotStore, SnapshotLoadFailure};
use crate::storage::atomic_io::sync_dir;

static NEXT_TEST_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let id = NEXT_TEST_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-lss-unit-{prefix}-{}-{id}", process::id()));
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

struct TestDriver(Duration);

impl TestDriver {
  fn drive<F: PortFuture>(&self, future: F) -> Result<F::Output, ()> {
    drive_port_future(future, self.0).ok_or(())
  }
}

fn driver() -> TestDriver {
  TestDriver(dilated(Duration::from_secs(5)))
}

fn snapshot(pid: &str, seq: u64, ts: u64) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    timestamp_millis: ts,
    payload: vec![seq as u8, 0xAA, 0xBB],
    serializer_id: 7,
    manifest: format!("snap-{seq}"),
  }
}

#[test]
fn failed_delete_dir_sync_preserves_pending_sync_until_retry_succeeds() {
  let dir = TempDir::new("delete-dir-sync");
  let drv = driver();
  let store = LocalSnapshotStore::open(dir.path(), file_dispatcher()).expect("open snapshot store");
  let snap = snapshot("orders", 1, 100);
  drv.drive(store.save_snapshot(snap)).expect("driver").expect("save snapshot");

  let snap_path = store.core.snapshot_path("orders", 1, 100);
  assert!(snap_path.exists());
  let sync_calls = AtomicUsize::new(0);

  let err = store
    .core
    .delete_matching_with(
      "orders",
      |s, t| s == 1 && t == 100,
      |_| {
        sync_calls.fetch_add(1, Ordering::Relaxed);
        Err(io::Error::other("simulated sync_dir failure"))
      },
    )
    .expect_err("delete must fail when sync_dir fails");
  assert!(matches!(err, SnapshotError::IoFailure(_)));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 1);
  assert!(!snap_path.exists(), "snapshot file was already unlinked before sync_dir failed");
  assert!(store.core.has_pending_dir_sync());

  let err = store
    .core
    .delete_matching_with(
      "orders",
      |s, t| s == 1 && t == 100,
      |_| {
        sync_calls.fetch_add(1, Ordering::Relaxed);
        Err(io::Error::other("simulated second sync_dir failure"))
      },
    )
    .expect_err("retry with zero matching files must still fail if sync_dir fails");
  assert!(matches!(err, SnapshotError::IoFailure(_)));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 2);
  assert!(store.core.has_pending_dir_sync());

  store
    .core
    .delete_matching_with(
      "orders",
      |s, t| s == 1 && t == 100,
      |root| {
        assert_eq!(root, store.root_dir());
        sync_calls.fetch_add(1, Ordering::Relaxed);
        sync_dir(root)
      },
    )
    .expect("retry succeeds once sync_dir succeeds");
  assert_eq!(sync_calls.load(Ordering::Relaxed), 3);
  assert!(!store.core.has_pending_dir_sync());

  store
    .core
    .delete_matching_with(
      "orders",
      |s, t| s == 1 && t == 100,
      |_| {
        sync_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
      },
    )
    .expect("subsequent no-op delete skips redundant sync_dir");
  assert_eq!(sync_calls.load(Ordering::Relaxed), 3);
  drop(store);

  let reopened = LocalSnapshotStore::open(dir.path(), file_dispatcher()).expect("reopen snapshot store");
  assert_eq!(
    drv.drive(reopened.load_snapshot("orders", SnapshotSelection::latest())).expect("driver").expect("load"),
    None
  );
}

#[test]
fn public_delete_and_save_clear_pending_dir_sync_after_failed_delete_sync() {
  let dir = TempDir::new("delete-sync-public-retry");
  let drv = driver();
  let store = LocalSnapshotStore::open(dir.path(), file_dispatcher()).expect("open snapshot store");
  let s1 = snapshot("payments", 1, 100);
  let s2 = snapshot("payments", 2, 200);
  let s3 = snapshot("payments", 3, 300);
  drv.drive(store.save_snapshot(s1)).expect("driver").expect("save s1");
  drv.drive(store.save_snapshot(s2)).expect("driver").expect("save s2");

  let err = store
    .core
    .delete_matching_with("payments", |s, _| s <= 2, |_| Err(io::Error::other("simulated sync_dir failure")))
    .expect_err("range delete must fail when sync_dir fails");
  assert!(matches!(err, SnapshotError::IoFailure(_)));
  assert!(store.core.has_pending_dir_sync());

  drv
    .drive(store.delete_snapshots("payments", SnapshotSelection::latest()))
    .expect("driver")
    .expect("retry delete_snapshots");
  assert!(!store.core.has_pending_dir_sync());

  drv.drive(store.save_snapshot(s3.clone())).expect("driver").expect("save s3");
  let err = store
    .core
    .delete_matching_with("payments", |s, _| s == 3, |_| Err(io::Error::other("simulated sync_dir failure")))
    .expect_err("delete s3 must fail when sync_dir fails");
  assert!(matches!(err, SnapshotError::IoFailure(_)));
  assert!(store.core.has_pending_dir_sync());

  drv.drive(store.save_snapshot(s3.clone())).expect("driver").expect("save_snapshot flushes dir sync");
  assert!(!store.core.has_pending_dir_sync());
  drop(store);

  let reopened = LocalSnapshotStore::open(dir.path(), file_dispatcher()).expect("reopen snapshot store");
  assert_eq!(
    drv.drive(reopened.load_snapshot("payments", SnapshotSelection::latest())).expect("driver").expect("load"),
    Some(s3)
  );
}

#[test]
fn failed_save_dir_sync_blocks_load_and_noop_delete_until_sync_succeeds() {
  let dir = TempDir::new("save-dir-sync");
  let drv = driver();
  let store = LocalSnapshotStore::open(dir.path(), file_dispatcher()).expect("open snapshot store");
  let s1 = snapshot("orders", 1, 100);
  let s2 = snapshot("orders", 2, 200);
  let sync_calls = AtomicUsize::new(0);

  let err = store
    .core
    .exec_save_with(s1.clone(), |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated save sync_dir failure"))
    })
    .expect_err("save must fail when sync_dir fails");
  assert!(matches!(err, SnapshotError::IoFailure(_)));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 1);
  assert!(store.core.has_pending_dir_sync());

  let load_err = store
    .core
    .exec_load_with("orders", SnapshotSelection::latest(), |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated load sync_dir failure"))
    })
    .expect_err("load must fail while save dir sync is pending");
  assert!(matches!(load_err, SnapshotError::IoFailure(_)));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 2);
  assert!(store.core.has_pending_dir_sync());

  let loaded = store
    .core
    .exec_load_with("orders", SnapshotSelection::latest(), |root| {
      assert_eq!(root, store.root_dir());
      sync_calls.fetch_add(1, Ordering::Relaxed);
      sync_dir(root)
    })
    .expect("load succeeds once sync_dir succeeds");
  assert_eq!(loaded, Some(s1));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 3);
  assert!(!store.core.has_pending_dir_sync());

  store
    .core
    .exec_save_with(s2.clone(), |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated second save sync_dir failure"))
    })
    .expect_err("second save must fail when sync_dir fails");
  assert!(store.core.has_pending_dir_sync());

  store
    .core
    .delete_matching_with(
      "orders",
      |s, _| s == 999,
      |root| {
        sync_calls.fetch_add(1, Ordering::Relaxed);
        sync_dir(root)
      },
    )
    .expect("no-op delete flushes pending save dir sync");
  assert_eq!(sync_calls.load(Ordering::Relaxed), 5);
  assert!(!store.core.has_pending_dir_sync());
  drop(store);

  let reopened = LocalSnapshotStore::open(dir.path(), file_dispatcher()).expect("reopen snapshot store");
  assert_eq!(
    drv.drive(reopened.load_snapshot("orders", SnapshotSelection::latest())).expect("driver").expect("load"),
    Some(s2)
  );
}

type Loaded = Result<Option<u64>, SnapshotError>;

fn load(store: &LocalSnapshotStore, pid: &str) -> Loaded {
  let loaded = driver().drive(store.load_snapshot(pid, SnapshotSelection::latest())).expect("driver");
  loaded.map(|record| record.map(|snapshot| snapshot.sequence_nr))
}

/// Damages a snapshot so that its error names `kind`.
fn damage(path: &Path, kind: u8) {
  let mut bytes = fs::read(path).expect("a saved snapshot");
  match kind {
    | 0 => bytes.truncate(3),
    | 1 => bytes[0] ^= 0xFF,
    | _ => *bytes.last_mut().expect("a frame") ^= 0xFF,
  }
  fs::write(path, bytes).expect("damage a snapshot");
}

/// Reports of a store: the sequence number, the error, and the remaining attempts.
type Reports = Arc<Mutex<Vec<(u64, String, usize)>>>;

/// Opens a store with the snapshots 1 to `saved` of `orders`. After a failure to read snapshot `N`,
/// `after_failure(N)` names the snapshots to delete.
fn store_with(
  dir: &TempDir,
  max_load_attempts: usize,
  saved: u64,
  after_failure: impl Fn(u64) -> Vec<u64> + Send + Sync + 'static,
) -> (LocalSnapshotStore, Reports) {
  let reports = Reports::default();
  let (sink, root) = (Arc::clone(&reports), dir.path().to_path_buf());
  let attempts = NonZeroUsize::new(max_load_attempts).expect("not zero");
  let store = LocalSnapshotStore::open_with(dir.path(), file_dispatcher(), attempts, move |failure| {
    assert_eq!((failure.persistence_id, failure.timestamp_millis), ("orders", failure.sequence_nr));
    let report = (failure.sequence_nr, failure.error.to_string(), failure.remaining_attempts);
    sink.lock().expect("reports").push(report);
    for seq in after_failure(failure.sequence_nr) {
      let suffix = format!("_{seq:020}_{seq:020}.snap");
      for entry in fs::read_dir(&root).expect("list the store") {
        let path = entry.expect("a store entry").path();
        if path.to_string_lossy().ends_with(&suffix) {
          fs::remove_file(path).expect("delete a snapshot");
        }
      }
    }
  })
  .expect("open snapshot store");
  for seq in 1..=saved {
    driver().drive(store.save_snapshot(snapshot("orders", seq, seq))).expect("driver").expect("save snapshot");
  }
  (store, reports)
}

/// Loads after the `damaged` newest of the snapshots 1 to `saved` were damaged, each in another way.
fn load_with_damaged(max_load_attempts: usize, saved: u64, damaged: u64) -> (Loaded, Vec<(u64, String, usize)>) {
  let dir = TempDir::new("damaged");
  let (store, reports) = store_with(&dir, max_load_attempts, saved, |_| Vec::new());
  for (kind, seq) in (saved - damaged + 1..=saved).rev().enumerate() {
    damage(&store.core.snapshot_path("orders", seq, seq), kind as u8);
  }
  let loaded = load(&store, "orders");
  let reports = reports.lock().expect("reports").clone();
  (loaded, reports)
}

#[test]
fn load_tries_the_newest_snapshots_and_reports_each_failure() {
  let default = LocalSnapshotStore::DEFAULT_MAX_LOAD_ATTEMPTS.get();
  assert_eq!(default, 3);
  assert_eq!(load_with_damaged(default, 5, 0), (Ok(Some(5)), Vec::new()));

  let (loaded, reports) = load_with_damaged(default, 5, 2);
  assert_eq!(loaded, Ok(Some(3)));
  assert_eq!(reports.iter().map(|(seq, _, left)| (*seq, *left)).collect::<Vec<_>>(), [(5, 2), (4, 1)]);

  // The last of three different errors is the one that the load returns.
  let (loaded, reports) = load_with_damaged(default, 5, 3);
  assert_eq!(reports.iter().map(|(seq, _, left)| (*seq, *left)).collect::<Vec<_>>(), [(5, 2), (4, 1), (3, 0)]);
  let errors: Vec<_> = reports.into_iter().map(|(_, error, _)| error).collect();
  assert!(errors[0] != errors[2] && errors[1] != errors[2], "{errors:?}");
  assert_eq!(loaded, Err(SnapshotError::IoFailure(errors[2].as_str().into())));

  // Fewer snapshots than attempts.
  let (loaded, reports) = load_with_damaged(default, 2, 2);
  assert_eq!(reports.iter().map(|(seq, _, left)| (*seq, *left)).collect::<Vec<_>>(), [(2, 1), (1, 0)]);
  assert_eq!(loaded, Err(SnapshotError::IoFailure(reports[1].1.as_str().into())));
}

#[test]
fn load_tries_as_many_snapshots_as_the_store_was_opened_with() {
  for attempts in 2..=4 {
    for damaged in 0..=4 {
      let (loaded, reports) = load_with_damaged(attempts, 5, damaged as u64);
      assert_eq!(loaded.ok(), (damaged < attempts).then_some(Some(5 - damaged as u64)), "{attempts}, {damaged}");
      let left: Vec<_> = reports.iter().map(|(_, _, left)| *left).collect();
      let expected: Vec<_> = (0..damaged.min(attempts)).map(|failed| (attempts - failed - 1).min(4 - failed)).collect();
      assert_eq!(left, expected, "{attempts}, {damaged}");
    }
  }
}

#[test]
fn a_store_does_not_open_with_a_single_load_attempt() {
  let dir = TempDir::new("single-attempt");
  let refused =
    LocalSnapshotStore::open_with(dir.path(), file_dispatcher(), NonZeroUsize::MIN, |_| ()).err().expect("one attempt");
  assert_eq!(refused.kind(), io::ErrorKind::InvalidInput);
  assert_eq!(refused.to_string(), "max_load_attempts must be at least 2");
  // The refused call holds no lock on the directory.
  LocalSnapshotStore::open(dir.path(), file_dispatcher()).expect("open snapshot store");
}

#[test]
fn a_snapshot_deleted_during_the_load_is_a_failed_attempt() {
  let dir = TempDir::new("deleted-attempt");
  let (store, reports) = store_with(&dir, 3, 5, |failed| if failed == 5 { vec![4] } else { Vec::new() });
  damage(&store.core.snapshot_path("orders", 5, 5), 0);
  damage(&store.core.snapshot_path("orders", 3, 3), 1);
  let loaded = load(&store, "orders");
  let reports = reports.lock().expect("reports").clone();
  assert_eq!(reports.iter().map(|(seq, _, left)| (*seq, *left)).collect::<Vec<_>>(), [(5, 2), (4, 1), (3, 0)]);
  assert_eq!(loaded, Err(SnapshotError::IoFailure(reports[2].1.as_str().into())));
}

#[test]
fn load_lists_the_files_again_when_the_last_snapshot_tried_was_deleted() {
  let dir = TempDir::new("deleted-last");
  let (store, reports) = store_with(&dir, 2, 5, |failed| if failed == 5 { vec![4] } else { Vec::new() });
  damage(&store.core.snapshot_path("orders", 5, 5), 0);
  assert_eq!(load(&store, "orders"), Ok(Some(3)));
  let reports = reports.lock().expect("reports").clone();
  assert_eq!(reports.iter().map(|(seq, _, left)| (*seq, *left)).collect::<Vec<_>>(), [(5, 1), (4, 0), (5, 1)]);
}

#[test]
fn a_snapshot_of_another_entity_is_no_attempt() {
  let dir = TempDir::new("other-entity");
  let attempts = NonZeroUsize::new(2).expect("not zero");
  let store = LocalSnapshotStore::open_with(dir.path(), file_dispatcher(), attempts, |failure| panic!("{failure}"))
    .expect("open");
  let (pid, other) = ("a".repeat(65), "b".repeat(65));
  for record in [snapshot(&pid, 1, 1), snapshot(&other, 2, 2), snapshot(&other, 3, 3)] {
    driver().drive(store.save_snapshot(record)).expect("driver").expect("save snapshot");
  }
  // Long identifiers are hashed, so that two of them can share a file name.
  for seq in [2, 3] {
    fs::rename(store.core.snapshot_path(&other, seq, seq), store.core.snapshot_path(&pid, seq, seq)).expect("rename");
  }
  assert_eq!(load(&store, &pid), Ok(Some(1)));
}

#[test]
fn a_load_failure_reads_like_the_line_in_the_log_of_pekko() {
  let error = io::Error::other("disk full");
  let failure = SnapshotLoadFailure {
    persistence_id: "orders",
    sequence_nr: 5,
    timestamp_millis: 7,
    error: &error,
    remaining_attempts: 2,
  };
  assert_eq!(failure.to_string(), "Error loading snapshot [orders, 5, 7], remaining attempts: [2]: disk full");
}

#[test]
fn a_load_failure_after_the_end_of_the_system_does_not_panic() {
  let system = ActorSystem::new("LoadFailureAfterEnd", Arc::new(ChannelBoundary::new()));
  let weak = system.downgrade();
  let write = write_to_log(&weak, "std.local-snapshot");
  drop(system);
  // The threads of the dispatchers finish the end of a dropped system.
  let end = Instant::now() + dilated(Duration::from_secs(10));
  while weak.event_stream().is_some() {
    assert!(Instant::now() < end, "the receiver does not keep the system");
    thread::yield_now();
  }
  let error = io::Error::from_raw_os_error(2);
  let failure = SnapshotLoadFailure {
    persistence_id: "orders",
    sequence_nr: 5,
    timestamp_millis: 7,
    error: &error,
    remaining_attempts: 0,
  };
  write(&failure);
  assert_eq!(failure.owned_error().to_string(), error.to_string());
}

#[test]
fn panic_in_load_failure_hook_returns_error_and_keeps_store_usable() {
  let dir = TempDir::new("panic-hook");
  let attempts = NonZeroUsize::new(2).expect("not zero");
  let store =
    LocalSnapshotStore::open_with(dir.path(), file_dispatcher(), attempts, |_| panic!("hook boom")).expect("open");
  for seq in [1, 2] {
    driver().drive(store.save_snapshot(snapshot("orders", seq, seq))).expect("driver").expect("save");
  }
  damage(&store.core.snapshot_path("orders", 2, 2), 0);

  let timeout = dilated(Duration::from_secs(2));
  let load_result = drive_port_future(store.load_snapshot("orders", SnapshotSelection::latest()), timeout)
    .expect("load must complete rather than time out");
  assert!(
    matches!(load_result, Err(SnapshotError::IoFailure(ref msg)) if msg.contains("hook boom")),
    "expected IoFailure containing panic message, got {load_result:?}"
  );

  drive_port_future(store.save_snapshot(snapshot("accounts", 1, 1)), timeout)
    .expect("subsequent save must complete")
    .expect("subsequent save must succeed");
  let loaded_other = drive_port_future(store.load_snapshot("accounts", SnapshotSelection::latest()), timeout)
    .expect("subsequent load must complete")
    .expect("subsequent load must succeed")
    .expect("snapshot exists");
  assert_eq!(loaded_other.sequence_nr, 1);
}

#[test]
fn blocked_save_does_not_block_load_save_or_delete_for_another_pid() {
  let dir = TempDir::new("parallel-snaps");
  let store = LocalSnapshotStore::open(dir.path(), file_dispatcher()).expect("open");
  let drv = driver();
  drv.drive(store.save_snapshot(snapshot("pid-b", 1, 10))).expect("driver").expect("seed pid-b");

  // Block a worker with a slow save for pid-a.
  let (started_tx, started_rx) = mpsc::channel::<()>();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  let core = Arc::clone(&store.core);
  let snap_a = snapshot("pid-a", 1, 10);
  store
    .stream_dispatcher
    .execute(Box::new(move || {
      drop(core.exec_save_with(snap_a, |root| {
        started_tx.send(()).expect("the test waits for the save");
        release_rx.recv().expect("released");
        sync_dir(root)
      }));
    }))
    .expect("the executor takes the task");
  started_rx.recv().expect("pid-a save blocked");

  // Load, save, and delete for other persistence IDs complete while pid-a's save is blocked.
  let loaded_b = drv
    .drive(store.load_snapshot("pid-b", SnapshotSelection::latest()))
    .expect("parallel load must not block")
    .expect("load ok")
    .expect("snapshot present");
  assert_eq!(loaded_b.sequence_nr, 1);

  drv.drive(store.save_snapshot(snapshot("pid-c", 2, 20))).expect("parallel save must not block").expect("save ok");

  drv.drive(store.delete_snapshot("pid-b", 1, None)).expect("parallel delete must not block").expect("delete ok");
  assert_eq!(
    drv.drive(store.load_snapshot("pid-b", SnapshotSelection::latest())).expect("load after delete").expect("ok"),
    None
  );

  release_tx.send(()).expect("release pid-a save");
}

#[test]
fn load_next_to_concurrent_saves_and_deletes_never_sees_partial_snapshot() {
  let dir = TempDir::new("concurrent-save-delete");
  let store = Arc::new(LocalSnapshotStore::open(dir.path(), file_dispatcher()).expect("open"));
  let stop = Arc::new(AtomicBool::new(false));

  let writer_store = Arc::clone(&store);
  let writer_stop = Arc::clone(&stop);
  let writer = thread::spawn(move || {
    let drv = driver();
    let mut seq = 1_u64;
    while !writer_stop.load(Ordering::Relaxed) && seq <= 40 {
      let mut rec = snapshot("hot", seq, seq * 10);
      rec.payload = vec![seq as u8; 4096];
      drv.drive(writer_store.save_snapshot(rec)).expect("driver").expect("save");
      if seq > 2 {
        drv.drive(writer_store.delete_snapshot("hot", seq - 2, None)).expect("driver").expect("delete");
      }
      seq += 1;
    }
  });

  let drv = driver();
  for _ in 0..40 {
    let loaded = drv.drive(store.load_snapshot("hot", SnapshotSelection::latest())).expect("driver").expect("load");
    if let Some(rec) = loaded {
      assert_eq!(rec.payload, vec![rec.sequence_nr as u8; 4096], "snapshot payload must never be partly written");
    }
  }
  stop.store(true, Ordering::Relaxed);
  writer.join().expect("writer join");
}

#[test]
fn snapshot_delete_always_syncs_dir_even_after_concurrent_sync_advances_generation() {
  let dir = TempDir::new("delete-always-syncs-dir");
  let store = LocalSnapshotStore::open(dir.path(), file_dispatcher()).expect("open");
  let drv = driver();
  drv.drive(store.save_snapshot(snapshot("orders", 1, 10))).expect("driver").expect("save");

  // Even when a concurrent save/load has already synced up to the current generation,
  // unlinking a snapshot must still invoke sync_parent after the unlink.
  let sync_calls = AtomicUsize::new(0);
  store
    .core
    .delete_matching_with(
      "orders",
      |s, _| s == 1,
      |root| {
        sync_calls.fetch_add(1, Ordering::Relaxed);
        sync_dir(root)
      },
    )
    .expect("delete succeeds");
  assert_eq!(sync_calls.load(Ordering::Relaxed), 1, "delete must sync directory after unlinking");
  assert!(!store.core.has_pending_dir_sync());

  // A concurrent load running before atomic_write_file's rename cannot clear a failed post-rename sync_dir.
  let err = store
    .core
    .exec_save_with(snapshot("orders", 2, 20), |_| Err(io::Error::other("post-rename sync failure")))
    .expect_err("save fails on sync_dir");
  assert!(matches!(err, SnapshotError::IoFailure(_)));
  assert!(store.core.has_pending_dir_sync(), "failed post-rename sync_dir must remain pending");
}

/// What a panic carries. Its drop panics as well.
struct LoudPayload;

impl Drop for LoudPayload {
  fn drop(&mut self) {
    panic!("the payload broke");
  }
}

/// Panics with a [`LoudPayload`] when it reads.
struct LoudSerializer;

impl Serializer for LoudSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(4014)
  }

  fn class_name(&self) -> &str {
    "example.LoudSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Vec::new())
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    panic_any(LoudPayload)
  }
}

/// It costs one attempt of the load, as any other state that cannot be read.
#[test]
fn a_loud_panic_of_a_serializer_is_a_state_that_cannot_be_read() {
  let setup = SerializationSetup::new(|_| vec![SerializerDetails::new("loud", Arc::new(LoudSerializer), Vec::new())]);
  let boundary = Arc::new(ChannelBoundary::new());
  let system = ActorSystem::with_setup("LoudSerializer", boundary, ActorSystemSetup::empty().with_setup(setup));
  let serialization = system.extension(&SerializationExtension).expect("the extension of the system");
  let record = SnapshotRecord { serializer_id: 4014, manifest: String::new(), ..snapshot("orders", 1, 1) };
  let refused = deserialize(&serialization, &record).expect_err("the serializer panics");
  assert_eq!(refused.kind(), io::ErrorKind::InvalidData);
}

const IN_CHILD: &str = "FRAKTOR_LOCAL_SNAPSHOT_STORE_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself: two panics
/// at once end the process.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let (_, module) = module_path!().split_once("::").expect("a module of the test binary");
  let path = format!("{module}::{name}");
  let output = process::Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &path, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// A value of the user. Its drop counts and panics.
struct Held(Arc<AtomicUsize>);

/// Captures the value in the closure that calls this.
const fn keep(_: &Held) {}

impl Drop for Held {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::AcqRel);
    panic!("the drop of a value panics (expected)");
  }
}

/// A store that is refused or that goes drops both of its functions (#4157).
#[test]
fn both_functions_of_a_store_go_once() {
  in_a_child_process("both_functions_of_a_store_go_once", || {
    let dir = TempDir::new("loud-functions");
    for attempts in 1..=2 {
      let dropped = Arc::new(AtomicUsize::new(0));
      let (hook, check) = (Held(Arc::clone(&dropped)), Held(Arc::clone(&dropped)));
      let store = LocalSnapshotStore::open_checking(
        dir.path(),
        file_dispatcher(),
        NonZeroUsize::new(attempts).expect("not zero"),
        move |_| keep(&hook),
        move |_| {
          keep(&check);
          Ok(())
        },
      );
      assert_eq!(store.is_ok(), attempts == 2);
      drop(store);
      assert_eq!(dropped.load(Ordering::Acquire), 2, "each function goes once");
    }
  });
}
