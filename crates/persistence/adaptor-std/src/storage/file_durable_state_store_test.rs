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
  thread,
  time::Duration,
};

use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  read_journal::ReadJournalOffset,
  PortFuture,
};
use fraktor_persistence_tck::{drive_port_future, file_dispatcher};
use fraktor_persistence_testkit::dilated;

use super::FileDurableStateStore;
use crate::storage::{atomic_io::sync_dir, tag_index::Window};

mod file_state_change_order_mbt_test;

static NEXT_TEST_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let id = NEXT_TEST_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-fds-unit-{prefix}-{}-{id}", process::id()));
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

fn record(pid: &str, rev: u64) -> DurableStateRecord {
  DurableStateRecord {
    persistence_id: pid.into(),
    revision: rev,
    payload: vec![rev as u8, 0x55, 0xAA],
    serializer_id: 3,
    manifest: format!("state-{rev}"),
    tag: "t1".into(),
    timestamp_millis: rev * 100,
  }
}

#[test]
fn failed_upsert_dir_sync_blocks_get_and_conflict_until_sync_succeeds() {
  let dir = TempDir::new("upsert-dir-sync");
  let drv = driver();
  let store = FileDurableStateStore::open(dir.path(), file_dispatcher()).expect("open durable state store");
  let r1 = record("orders", 1);
  let sync_calls = AtomicUsize::new(0);

  let err = store
    .core
    .exec_upsert_with(r1.clone(), |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated upsert sync_dir failure"))
    })
    .expect_err("upsert must fail when sync_dir fails");
  assert!(matches!(err, DurableStateError::IoFailure(_)));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 1);
  assert!(store.core.pending_dir_sync().is_some());

  let get_err = store
    .core
    .exec_get_with("orders", |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated get sync_dir failure"))
    })
    .expect_err("get must not expose unsynced upsert while sync_dir fails");
  assert!(matches!(get_err, DurableStateError::IoFailure(_)));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 2);
  assert!(store.core.pending_dir_sync().is_some());

  let retry_err = store
    .core
    .exec_upsert_with(r1.clone(), |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated retry sync_dir failure"))
    })
    .expect_err("retry must fail with IoFailure instead of RevisionConflict while sync_dir fails");
  assert!(matches!(retry_err, DurableStateError::IoFailure(_)));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 3);
  assert!(store.core.pending_dir_sync().is_some());

  let loaded = store
    .core
    .exec_get_with("orders", |root| {
      assert_eq!(root, store.root_dir());
      sync_calls.fetch_add(1, Ordering::Relaxed);
      sync_dir(root)
    })
    .expect("get succeeds once sync_dir succeeds");
  assert_eq!(loaded, (Some(r1.clone()), 1));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 4);
  assert_eq!(store.core.pending_dir_sync(), None);

  let loaded_again = store
    .core
    .exec_get_with("orders", |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Ok(())
    })
    .expect("subsequent get skips redundant sync_dir");
  assert_eq!(loaded_again, (Some(r1.clone()), 1));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 4);
  drop(store);

  let reopened = FileDurableStateStore::open(dir.path(), file_dispatcher()).expect("reopen durable state store");
  assert_eq!(drv.drive(reopened.get_object("orders")).expect("driver").expect("get"), (Some(r1), 1));
}

#[test]
fn failed_delete_dir_sync_blocks_conflict_and_get_until_sync_succeeds() {
  let dir = TempDir::new("delete-dir-sync");
  let drv = driver();
  let store = FileDurableStateStore::open(dir.path(), file_dispatcher()).expect("open durable state store");
  drv.drive(store.upsert_object(record("payments", 1))).expect("driver").expect("upsert rev 1");
  assert_eq!(store.core.pending_dir_sync(), None);

  let sync_calls = AtomicUsize::new(0);
  let err = store
    .core
    .exec_delete_with("payments", Some(2), |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated delete sync_dir failure"))
    })
    .expect_err("delete must fail when sync_dir fails");
  assert!(matches!(err, DurableStateError::IoFailure(_)));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 1);
  assert!(store.core.pending_dir_sync().is_some());

  let retry_err = store
    .core
    .exec_delete_with("payments", Some(2), |_| {
      sync_calls.fetch_add(1, Ordering::Relaxed);
      Err(io::Error::other("simulated retry sync_dir failure"))
    })
    .expect_err("retry must fail with IoFailure instead of RevisionConflict while sync_dir fails");
  assert!(matches!(retry_err, DurableStateError::IoFailure(_)));
  assert_eq!(sync_calls.load(Ordering::Relaxed), 2);
  assert!(store.core.pending_dir_sync().is_some());

  let conflict = store
    .core
    .exec_delete_with("payments", Some(2), |root| {
      assert_eq!(root, store.root_dir());
      sync_calls.fetch_add(1, Ordering::Relaxed);
      sync_dir(root)
    })
    .expect_err("retry reports RevisionConflict only after sync_dir succeeds");
  assert_eq!(conflict, DurableStateError::RevisionConflict { expected: 3, actual: 2 });
  assert_eq!(sync_calls.load(Ordering::Relaxed), 3);
  assert_eq!(store.core.pending_dir_sync(), None);
  drop(store);

  let reopened = FileDurableStateStore::open(dir.path(), file_dispatcher()).expect("reopen durable state store");
  assert_eq!(drv.drive(reopened.get_object("payments")).expect("driver").expect("get"), (None, 2));
}

/// Without an order of the calls, two of them read the same revision and both succeed.
#[test]
fn one_of_many_concurrent_updates_of_a_revision_succeeds() {
  const WRITERS: u64 = 8;
  let dir = TempDir::new("concurrent-upserts");
  let store = FileDurableStateStore::open(dir.path(), file_dispatcher()).expect("open durable state store");
  let driver = driver();
  for revision in 1..=10 {
    let accepted = thread::scope(|scope| {
      let writers: Vec<_> = (0..WRITERS)
        .map(|_| scope.spawn(|| driver.drive(store.upsert_object(record("p1", revision))).expect("driver").is_ok()))
        .collect();
      let mut accepted = 0;
      for writer in writers {
        accepted += usize::from(writer.join().expect("a writer"));
      }
      accepted
    });
    assert_eq!(accepted, 1, "revision {revision}");
  }
}

const ALL: Window = Window { after: 0, to: u64::MAX, limit: 10 };

/// Offset, revision and kind of each change with the tag of [`record`].
fn changes(store: &FileDurableStateStore) -> Vec<(ReadJournalOffset, u64, bool)> {
  let page = store.core.query_changes("t1", ALL).expect("page");
  page.rows.into_iter().map(|row| (row.offset, row.revision, row.payload.is_none())).collect()
}

/// `get` does not show an unsynced update either.
#[test]
fn a_change_query_shows_an_update_only_after_its_directory_sync() {
  let dir = TempDir::new("unsynced-change");
  let store = FileDurableStateStore::open(dir.path(), file_dispatcher()).expect("open durable state store");
  store.core.exec_upsert(record("orders", 1)).expect("first");
  store.core.exec_upsert_with(record("orders", 2), |_| Err(io::Error::other("no sync"))).expect_err("second");
  // The file holds the second revision now, and the index the first one.
  assert_eq!(changes(&store), []);
  store.core.exec_get("orders").expect("get completes the sync");
  assert_eq!(changes(&store), [(ReadJournalOffset::Sequence(2), 2, false)]);
}

/// `PersistenceTestKitDurableStateStore.scala:85-97`
#[test]
fn a_deletion_keeps_the_tag_and_an_unknown_state_has_no_change() {
  let dir = TempDir::new("tombstone");
  {
    let store = FileDurableStateStore::open(dir.path(), file_dispatcher()).expect("open durable state store");
    store.core.exec_delete("unknown", None).expect("delete nothing");
    store.core.exec_upsert(record("orders", 1)).expect("upsert");
    store.core.exec_delete("orders", Some(2)).expect("delete");
  }
  let store = FileDurableStateStore::open(dir.path(), file_dispatcher()).expect("reopen durable state store");
  let page = store.core.query_changes("t1", ALL).expect("page");
  let [change] = page.rows.as_slice() else { panic!("one change, not {:?}", page.rows) };
  assert_eq!((change.persistence_id.as_str(), change.revision, &change.payload), ("orders", 2, &None));
  assert_eq!((change.tag.as_str(), &change.offset, &page.highest), ("t1", &page.highest, &change.offset));
  assert!(change.timestamp_millis > 100, "the time of the deletion");
  assert_eq!(store.core.query_changes("", ALL).expect("page").rows, []);
  store.core.exec_upsert(record("orders", 3)).expect("store again");
  assert_eq!(changes(&store), [(ReadJournalOffset::Sequence(4), 3, false)]);
}
