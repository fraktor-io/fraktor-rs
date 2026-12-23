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
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use fraktor_persistence_testkit::dilated;

use super::LocalSnapshotStore;
use crate::{driver::SyncDriver, storage::atomic_io::sync_dir};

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
    fs::remove_dir_all(&self.0).ok();
  }
}

fn driver() -> SyncDriver {
  SyncDriver::new().with_timeout(dilated(Duration::from_secs(5)))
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
  let mut store = LocalSnapshotStore::open(dir.path()).expect("open snapshot store");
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

  let reopened = LocalSnapshotStore::open(dir.path()).expect("reopen snapshot store");
  assert_eq!(
    drv.drive(reopened.load_snapshot("orders", SnapshotSelection::latest())).expect("driver").expect("load"),
    None
  );
}

#[test]
fn public_delete_and_save_clear_pending_dir_sync_after_failed_delete_sync() {
  let dir = TempDir::new("delete-sync-public-retry");
  let drv = driver();
  let mut store = LocalSnapshotStore::open(dir.path()).expect("open snapshot store");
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

  let reopened = LocalSnapshotStore::open(dir.path()).expect("reopen snapshot store");
  assert_eq!(
    drv.drive(reopened.load_snapshot("payments", SnapshotSelection::latest())).expect("driver").expect("load"),
    Some(s3)
  );
}

#[test]
fn failed_save_dir_sync_blocks_load_and_noop_delete_until_sync_succeeds() {
  let dir = TempDir::new("save-dir-sync");
  let drv = driver();
  let store = LocalSnapshotStore::open(dir.path()).expect("open snapshot store");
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

  let reopened = LocalSnapshotStore::open(dir.path()).expect("reopen snapshot store");
  assert_eq!(
    drv.drive(reopened.load_snapshot("orders", SnapshotSelection::latest())).expect("driver").expect("load"),
    Some(s2)
  );
}

/// Loads after the `damaged` newest of the snapshots 1 to `saved` were damaged.
fn load_with_damaged(saved: u64, damaged: u64) -> Result<Option<u64>, SnapshotError> {
  let dir = TempDir::new("damaged");
  let drv = driver();
  let mut store = LocalSnapshotStore::open(dir.path()).expect("open snapshot store");
  for seq in 1..=saved {
    drv.drive(store.save_snapshot(snapshot("orders", seq, seq))).expect("driver").expect("save snapshot");
  }
  for seq in saved - damaged + 1..=saved {
    fs::write(store.core.snapshot_path("orders", seq, seq), b"damaged").expect("damage a snapshot");
  }
  let loaded = drv.drive(store.load_snapshot("orders", SnapshotSelection::latest())).expect("driver");
  loaded.map(|record| record.map(|snapshot| snapshot.sequence_nr))
}

#[test]
fn load_tries_the_three_newest_snapshots() {
  assert_eq!(load_with_damaged(5, 0), Ok(Some(5)));
  assert_eq!(load_with_damaged(5, 1), Ok(Some(4)));
  assert_eq!(load_with_damaged(5, 2), Ok(Some(3)));
  let failed = Err(SnapshotError::IoFailure("invalid frame magic".into()));
  assert_eq!(load_with_damaged(5, 3), failed);
  assert_eq!(load_with_damaged(2, 2), failed);
}
