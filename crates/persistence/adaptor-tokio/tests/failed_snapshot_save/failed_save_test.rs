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

//! A failed save leaves no snapshot behind, and the caller learns only about the save.

use std::{sync::mpsc::Sender, time::Duration};

use fraktor_persistence_adaptor_tokio::{
  driver::{TokioDriver, TokioDriverError},
  supervisor::{TokioPersistenceRequest, TokioPersistenceResponse, TokioTaskSupervisor},
  TokioPluginRegistry,
};
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection};
use fraktor_persistence_testkit::dilated;
use tokio::{
  select,
  task::yield_now,
  time::{timeout, Instant},
};

use crate::answering_store::{AnsweringStore, SaveEnd};

type Supervisor = TokioTaskSupervisor<TokioPluginRegistry>;

/// Polls that let every task reach its next wait on a single-threaded runtime.
const SETTLE_POLLS: usize = 50;

pub(crate) async fn settle() {
  for _ in 0..SETTLE_POLLS {
    yield_now().await;
  }
}

/// Saves a snapshot with `timestamp`, which also names it for the store.
pub(crate) fn save(sequence_nr: u64, timestamp: u64) -> TokioPersistenceRequest {
  TokioPersistenceRequest::SaveSnapshot {
    plugin_id: None,
    snapshot: SnapshotRecord {
      persistence_id: "account-1".into(),
      sequence_nr,
      timestamp_millis: timestamp,
      payload: vec![1],
      serializer_id: 1,
      manifest: String::new(),
    },
  }
}

/// The timestamp of the snapshot that a recovery loads.
pub(crate) async fn load(supervisor: &mut Supervisor) -> Option<u64> {
  let request = TokioPersistenceRequest::LoadSnapshot {
    plugin_id: None,
    persistence_id: "account-1".into(),
    selection: SnapshotSelection::latest(),
  };
  let (session, id) = supervisor.spawn_request(request);
  match supervisor.recv_reply_for(session, id).await.expect("a reply").outcome {
    | Ok(TokioPersistenceResponse::LoadSnapshot(Ok(loaded))) => loaded.map(|snapshot| snapshot.timestamp_millis),
    | other => panic!("unexpected end {other:?}"),
  }
}

fn supervisor(store: &AnsweringStore) -> Supervisor {
  TokioTaskSupervisor::new(store.registry(), TokioDriver::new())
}

async fn outcome(supervisor: &mut Supervisor) -> Result<TokioPersistenceResponse, TokioDriverError> {
  supervisor.recv_reply().await.expect("a reply").outcome
}

fn failed() -> TokioPersistenceResponse {
  TokioPersistenceResponse::SaveSnapshot(Err(SnapshotError::IoFailure("the save fails".into())))
}

#[tokio::test]
async fn a_recovery_does_not_load_a_snapshot_whose_save_has_failed() {
  let store = AnsweringStore::default();
  let mut supervisor = supervisor(&store);
  supervisor.spawn_request(save(1, 1));
  settle().await;
  store.answer(1, SaveEnd::Saved);
  assert_eq!(outcome(&mut supervisor).await, Ok(TokioPersistenceResponse::SaveSnapshot(Ok(()))));

  supervisor.spawn_request(save(2, 2));
  settle().await;
  store.answer(2, SaveEnd::FailedButStored);
  assert_eq!(outcome(&mut supervisor).await, Ok(failed()));
  assert_eq!(load(&mut supervisor).await, Some(1), "the snapshot of the failed save is gone");
  assert_eq!(store.deletions(), [2]);
}

#[tokio::test(start_paused = true)]
async fn a_save_that_exceeds_its_limit_is_deleted_before_the_caller_learns_about_it() {
  let store = AnsweringStore::default();
  let mut supervisor = supervisor(&store);
  let started = Instant::now();
  supervisor.spawn_request(save(1, 1));
  assert_eq!(outcome(&mut supervisor).await, Err(TokioDriverError::TimedOut));
  assert_eq!(started.elapsed(), Duration::from_secs(20));
  assert_eq!(load(&mut supervisor).await, None);
  assert_eq!(store.deletions(), [1]);

  // As in Pekko, the store may still finish the save after the deletion.
  store.answer(1, SaveEnd::Saved);
  settle().await;
  assert_eq!(store.timestamps(), [1]);
  assert_eq!(store.deletions(), [1]);
}

#[tokio::test]
async fn a_save_fails_and_is_deleted_also_when_nobody_waits_for_it() {
  let store = AnsweringStore::default();
  let mut supervisor = supervisor(&store);
  let (_, id) = supervisor.spawn_request(save(1, 1));
  settle().await;
  assert!(supervisor.cancel(id));
  assert_eq!(outcome(&mut supervisor).await, Err(TokioDriverError::Cancelled));
  assert_eq!(store.deletions(), [0_u64; 0]);

  supervisor.spawn_request(save(2, 2));
  settle().await;
  supervisor.restart();
  store.answer(1, SaveEnd::FailedButStored);
  store.answer(2, SaveEnd::FailedButStored);
  settle().await;
  assert_eq!(store.deletions(), [1, 2]);
  assert_eq!(store.timestamps(), [0_u64; 0]);
}

#[tokio::test]
async fn a_save_that_panics_is_deleted() {
  let store = AnsweringStore::default();
  let mut supervisor = supervisor(&store);
  supervisor.spawn_request(save(1, 1));
  settle().await;
  store.answer(1, SaveEnd::Panicked);
  assert_eq!(outcome(&mut supervisor).await, Err(TokioDriverError::Panicked));
  assert_eq!(load(&mut supervisor).await, None);
  assert_eq!(store.deletions(), [1]);
}

#[tokio::test]
async fn a_new_save_with_the_same_sequence_number_survives_the_deletion() {
  let store = AnsweringStore::default();
  let mut supervisor = supervisor(&store);
  supervisor.spawn_request(save(1, 1));
  settle().await;
  store.answer(1, SaveEnd::FailedButStored);
  assert_eq!(outcome(&mut supervisor).await, Ok(failed()));

  supervisor.spawn_request(save(1, 2));
  settle().await;
  store.answer(2, SaveEnd::Saved);
  assert_eq!(outcome(&mut supervisor).await, Ok(TokioPersistenceResponse::SaveSnapshot(Ok(()))));
  assert_eq!(load(&mut supervisor).await, Some(2));
  assert_eq!(store.deletions(), [1]);
}

#[tokio::test]
async fn the_result_of_the_deletion_has_no_reply() {
  let store = AnsweringStore::with_failing_deletions();
  let mut supervisor = supervisor(&store);
  supervisor.spawn_request(save(1, 1));
  settle().await;
  store.answer(1, SaveEnd::Failed);
  assert_eq!(outcome(&mut supervisor).await, Ok(failed()));
  settle().await;
  assert_eq!(store.deletions(), [1]);
  assert_eq!(supervisor.in_flight_count(), 0);
  select! {
    biased;
    reply = supervisor.recv_raw() => panic!("a reply that nobody asked for: {reply:?}"),
    () = yield_now() => {},
  }
}

/// Makes the store block its thread in a call, until the result is dropped.
async fn block(store: &AnsweringStore, supervisor: &mut Supervisor) -> Sender<()> {
  let release = store.block_bulk_deletion();
  supervisor.spawn_request(TokioPersistenceRequest::DeleteSnapshots {
    plugin_id: None,
    persistence_id: "account-2".into(),
    selection: SnapshotSelection::latest(),
  });
  while !store.is_blocked() {
    yield_now().await;
  }
  release
}

async fn assert_no_reply(supervisor: &mut Supervisor) {
  let early = timeout(dilated(Duration::from_millis(100)), supervisor.recv_raw()).await;
  assert!(early.is_err(), "a reply before the store is free: {early:?}");
}

/// `SnapshotStore.scala:65-84`: the store actor gets the end of a save as a message to itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_end_of_a_save_waits_until_the_store_has_taken_the_calls_before_it() {
  for (end, expected) in
    [(SaveEnd::Saved, TokioPersistenceResponse::SaveSnapshot(Ok(()))), (SaveEnd::FailedButStored, failed())]
  {
    let store = AnsweringStore::default();
    let mut supervisor = supervisor(&store);
    let (session, id) = supervisor.spawn_request(save(1, 1));
    while !store.has_open_save(1) {
      yield_now().await;
    }
    let release = block(&store, &mut supervisor).await;
    store.answer(1, end);
    assert_no_reply(&mut supervisor).await;
    assert_eq!(store.deletions(), [0_u64; 0]);

    drop(release);
    assert_eq!(supervisor.recv_reply_for(session, id).await.expect("a reply").outcome, Ok(expected));
    assert_eq!(store.deletions().is_empty(), end == SaveEnd::Saved, "the deletion comes before the failure");
  }
}

/// `SnapshotStore.scala:93-104`: the end of a deletion is a message to the store actor, too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_end_of_a_deletion_waits_until_the_store_has_taken_the_calls_before_it() {
  let store = AnsweringStore::default();
  let mut supervisor = supervisor(&store);
  store.hold_deletions();
  let (session, id) = supervisor.spawn_request(TokioPersistenceRequest::DeleteSnapshot {
    plugin_id: None,
    persistence_id: "account-1".into(),
    sequence_nr: 1,
    timestamp_millis: None,
  });
  while store.deletions().is_empty() {
    yield_now().await;
  }
  let release = block(&store, &mut supervisor).await;
  store.answer_deletion(1);
  assert_no_reply(&mut supervisor).await;

  drop(release);
  let outcome = supervisor.recv_reply_for(session, id).await.expect("a reply").outcome;
  assert_eq!(outcome, Ok(TokioPersistenceResponse::DeleteSnapshot(Ok(()))));
}

/// `CircuitBreaker.scala:833-837`: the limit counts on a thread of the scheduler from before the call, so it also ends a
/// save that blocks the thread of the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_save_that_blocks_its_thread_past_its_limit_fails_and_is_deleted() {
  let store = AnsweringStore::default();
  let mut supervisor = supervisor(&store);
  let release = store.block_save();
  let limit = dilated(Duration::from_millis(50));
  supervisor.spawn_request_with_timeout(save(1, 1), limit);
  while !store.has_blocked_save() {
    yield_now().await;
  }
  // The end at the limit is a message to the store, too, so the reply waits for the thread.
  assert_no_reply(&mut supervisor).await;
  drop(release);
  assert_eq!(outcome(&mut supervisor).await, Err(TokioDriverError::TimedOut));
  assert_eq!(store.deletions(), [1]);
  assert_eq!(store.timestamps(), [0_u64; 0]);
}

/// `CommonSnapshotTests.scala`, "fail next snapshot".
#[tokio::test]
async fn consecutive_failures_do_not_harm_the_next_snapshot() {
  let store = AnsweringStore::default();
  for (timestamp, end) in [(1, SaveEnd::Failed), (2, SaveEnd::Failed), (3, SaveEnd::Saved)] {
    let mut supervisor = supervisor(&store);
    assert_eq!(load(&mut supervisor).await, None);
    supervisor.spawn_request(save(1, timestamp));
    settle().await;
    store.answer(timestamp, end);
    let expected = if end == SaveEnd::Saved { TokioPersistenceResponse::SaveSnapshot(Ok(())) } else { failed() };
    assert_eq!(outcome(&mut supervisor).await, Ok(expected));
  }
  assert_eq!(store.timestamps(), [3]);
}

/// `OptionalSnapshotStoreSpec.scala`, "fail if PersistentActor tries to saveSnapshot without snapshot-store available".
#[tokio::test]
async fn a_save_without_a_snapshot_store_fails() {
  let mut supervisor = TokioTaskSupervisor::new(TokioPluginRegistry::new(), TokioDriver::new());
  supervisor.spawn_request(save(1, 1));
  let outcome = outcome(&mut supervisor).await;
  assert!(matches!(outcome, Ok(TokioPersistenceResponse::SaveSnapshot(Err(_)))), "{outcome:?}");
}
