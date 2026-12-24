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

//! A slow call delays neither the start of other calls nor the replies of other plugins.

use std::time::Duration;

use fraktor_persistence_adaptor_tokio::{
  driver::{TokioDriver, TokioDriverError, TokioDriverShutdown},
  supervisor::{TokioPersistenceRequest, TokioPersistenceResponse, TokioTaskSupervisor},
  TokioPluginRegistry,
};
use fraktor_persistence_port::{
  journal::{JournalRecord, JournalWriteBatch},
  snapshot::SnapshotRecord,
};
use fraktor_persistence_testkit::dilated;
use tokio::{
  runtime::Builder,
  select,
  task::yield_now,
  time::{sleep, timeout, Instant},
};

use crate::gated_store::GatedStore;

/// Polls that let every task reach its next wait on a single-threaded runtime.
const SETTLE_POLLS: usize = 50;

pub(crate) fn request(kind: &str, persistence_id: &str) -> TokioPersistenceRequest {
  let persistence_id = persistence_id.to_owned();
  match kind {
    | "write" => {
      let record = JournalRecord {
        persistence_id: persistence_id.clone(),
        sequence_nr: 1,
        payload: vec![1],
        serializer_id: 1,
        manifest: String::new(),
        adapter_manifest: String::new(),
        writer_uuid: "writer".into(),
        timestamp_millis: 0,
        tags: Vec::new(),
        deleted: false,
      };
      let batch = JournalWriteBatch::new(persistence_id, vec![record]).expect("batch");
      TokioPersistenceRequest::WriteMessages { plugin_id: None, batches: vec![batch] }
    },
    | "replay" => TokioPersistenceRequest::ReplayMessages {
      plugin_id: None,
      persistence_id,
      session_id: 1,
      batch_id: 1,
      from_sequence_nr: 1,
      to_sequence_nr: 1,
      raw_offset: 0,
      max: 1,
    },
    | "saveSnapshot" => TokioPersistenceRequest::SaveSnapshot {
      plugin_id: None,
      snapshot: SnapshotRecord {
        persistence_id,
        sequence_nr: 1,
        timestamp_millis: 0,
        payload: vec![1],
        serializer_id: 1,
        manifest: String::new(),
      },
    },
    | "getState" => TokioPersistenceRequest::GetObject { plugin_id: None, persistence_id },
    | other => panic!("unknown kind {other}"),
  }
}

async fn settle() {
  for _ in 0..SETTLE_POLLS {
    yield_now().await;
  }
}

#[tokio::test]
async fn replies_to_writes_keep_the_order_of_the_requests_by_default() {
  let store = GatedStore::default();
  let mut supervisor = TokioTaskSupervisor::new(store.registry(), TokioDriver::new());
  let (_, first) = supervisor.spawn_request(request("write", "account-1"));
  let (_, second) = supervisor.spawn_request(request("write", "account-2"));
  settle().await;
  assert!(store.is_open("write", "account-2"), "the second write waits for the first one");

  store.answer("write", "account-2");
  settle().await;
  select! {
    biased;
    reply = supervisor.recv_reply() => panic!("the reply {reply:?} overtakes the first write"),
    () = yield_now() => {},
  }

  store.answer("write", "account-1");
  assert_eq!(supervisor.recv_reply().await.expect("reply").request_id, first);
  assert_eq!(supervisor.recv_reply().await.expect("reply").request_id, second);
}

#[tokio::test]
async fn a_write_completes_while_the_write_of_another_persistence_id_is_open() {
  let store = GatedStore::default();
  let mut supervisor =
    TokioTaskSupervisor::new(store.registry(), TokioDriver::new()).with_write_response_global_order(false);
  let (_, first) = supervisor.spawn_request(request("write", "account-1"));
  settle().await;
  let (_, second) = supervisor.spawn_request(request("write", "account-2"));
  settle().await;
  assert!(store.is_open("write", "account-1"), "the first write has started");
  assert!(store.is_open("write", "account-2"), "the second write waits for the first one");

  store.answer("write", "account-2");
  let reply = supervisor.recv_reply().await.expect("reply");
  assert_eq!(reply.request_id, second);
  assert_eq!(reply.outcome, Ok(TokioPersistenceResponse::WriteMessages(Ok(vec![Ok(())]))));
  assert!(store.is_open("write", "account-1"), "the first write is still open");

  store.answer("write", "account-1");
  assert_eq!(supervisor.recv_reply().await.expect("reply").request_id, first);
}

#[tokio::test]
async fn a_snapshot_save_completes_while_a_journal_write_is_open() {
  let store = GatedStore::default();
  let mut supervisor = TokioTaskSupervisor::new(store.registry(), TokioDriver::new());
  supervisor.spawn_request(request("write", "account-1"));
  settle().await;
  let (_, save) = supervisor.spawn_request(request("saveSnapshot", "account-1"));
  settle().await;
  assert!(store.is_open("saveSnapshot", "account-1"), "the save waits for the write");

  store.answer("saveSnapshot", "account-1");
  let reply = supervisor.recv_reply().await.expect("reply");
  assert_eq!(reply.request_id, save);
  assert_eq!(reply.outcome, Ok(TokioPersistenceResponse::SaveSnapshot(Ok(()))));
  assert!(store.is_open("write", "account-1"), "the write is still open");
}

async fn reached(condition: impl Fn() -> bool) {
  let wait = async {
    while !condition() {
      sleep(dilated(Duration::from_millis(1))).await;
    }
  };
  timeout(dilated(Duration::from_secs(10)), wait).await.expect("the condition holds in time");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_cancelled_write_reaches_the_store_before_a_later_replay_and_runs_to_its_end() {
  let store = GatedStore::default();
  let mut supervisor = TokioTaskSupervisor::new(store.registry(), TokioDriver::new());
  let release = store.block_next("write", "account-1");
  let (_, write) = supervisor.spawn_request(request("write", "account-1"));
  reached(|| store.has_reached_block()).await;

  assert!(supervisor.cancel(write));
  let reply = timeout(dilated(Duration::from_secs(10)), supervisor.recv_reply()).await;
  let reply = reply.expect("the reply does not wait for the poll").expect("reply");
  assert_eq!((reply.request_id, reply.outcome), (write, Err(TokioDriverError::Cancelled)));

  let (_, replay) = supervisor.spawn_request(request("replay", "account-1"));
  supervisor.spawn_request(request("saveSnapshot", "account-1"));
  reached(|| store.is_open("saveSnapshot", "account-1")).await;
  sleep(dilated(Duration::from_millis(50))).await;
  assert!(!store.is_open("replay", "account-1"), "the replay reads before the store has the write");

  drop(release);
  reached(|| store.is_open("replay", "account-1")).await;
  assert_eq!(store.received(|call| call.kind), ["saveSnapshot", "write", "replay"]);
  store.answer("write", "account-1");
  reached(|| store.received(|call| call.is_finished)[1]).await;
  store.answer("replay", "account-1");
  let reply = supervisor.recv_reply().await.expect("reply");
  assert_eq!(reply.request_id, replay, "the late result of the write is dropped");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_journal_receives_the_calls_in_the_order_of_the_requests() {
  let store = GatedStore::default();
  let mut supervisor = TokioTaskSupervisor::new(store.registry(), TokioDriver::new());
  let ids: Vec<String> = (0..200).map(|number| format!("account-{number}")).collect();
  for (number, id) in ids.iter().enumerate() {
    supervisor.spawn_request(request(if number % 2 == 0 { "write" } else { "replay" }, id));
  }
  reached(|| store.received(|_| ()).len() == ids.len()).await;
  assert_eq!(store.received(|call| call.persistence_id.clone()), ids);
}

#[tokio::test]
async fn a_write_that_panics_or_times_out_releases_the_later_replies() {
  let store = GatedStore::default();
  let mut supervisor = TokioTaskSupervisor::new(store.registry(), TokioDriver::new());
  let limit = dilated(Duration::from_millis(20));
  let (_, slow) = supervisor.spawn_request_with_timeout(request("write", "account-1"), limit);
  let (_, broken) = supervisor.spawn_request(request("write", "panics"));
  let (_, last) = supervisor.spawn_request(request("write", "account-2"));
  settle().await;
  store.answer("write", "account-2");

  let mut replies = Vec::new();
  for _ in 0..3 {
    let reply = supervisor.recv_reply().await.expect("reply");
    replies.push((reply.request_id, reply.outcome));
  }
  assert_eq!(
    replies,
    [
      (slow, Err(TokioDriverError::TimedOut)),
      (broken, Err(TokioDriverError::Panicked)),
      (last, Ok(TokioPersistenceResponse::WriteMessages(Ok(vec![Ok(())])))),
    ]
  );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_timeout_of_a_call_counts_from_the_moment_when_the_store_receives_it() {
  let store = GatedStore::default();
  // Without the order of the replies, the reply to the second write shows its own end.
  let mut supervisor =
    TokioTaskSupervisor::new(store.registry(), TokioDriver::new()).with_write_response_global_order(false);
  let release = store.block_next("write", "account-1");
  let (_, first) = supervisor.spawn_request(request("write", "account-1"));
  reached(|| store.has_reached_block()).await;
  let limit = dilated(Duration::from_millis(500));
  let (_, second) = supervisor.spawn_request_with_timeout(request("write", "account-2"), limit);

  let early = timeout(limit + limit / 2, supervisor.recv_reply()).await;
  assert!(early.is_err(), "the store does not have the second write yet, but its reply is {early:?}");
  let released = Instant::now();
  drop(release);
  let reply = supervisor.recv_reply().await.expect("reply");
  assert_eq!((reply.request_id, reply.outcome), (second, Err(TokioDriverError::TimedOut)));
  assert!(released.elapsed() >= limit, "the wait for the first write used up the limit");

  store.answer("write", "account-1");
  assert_eq!(supervisor.recv_reply().await.expect("reply").request_id, first);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_durable_state_call_does_not_wait_for_a_blocked_one() {
  let store = GatedStore::default();
  let mut supervisor = TokioTaskSupervisor::new(store.registry(), TokioDriver::new());
  let release = store.block_next("getState", "account-1");
  supervisor.spawn_request(request("getState", "account-1"));
  reached(|| store.has_reached_block()).await;

  let (_, second) = supervisor.spawn_request(request("getState", "account-2"));
  reached(|| store.is_open("getState", "account-2")).await;
  store.answer("getState", "account-2");
  assert_eq!(supervisor.recv_reply().await.expect("reply").request_id, second);
  drop(release);
}

/// The next `count` replies. Fails when one arrives before `answer` ends the write that holds them back.
async fn replies_after(
  supervisor: &mut TokioTaskSupervisor<TokioPluginRegistry>,
  count: usize,
  answer: impl FnOnce(),
) -> Vec<(u64, Result<TokioPersistenceResponse, TokioDriverError>)> {
  let early = timeout(dilated(Duration::from_millis(50)), supervisor.recv_reply()).await;
  assert!(early.is_err(), "the reply {early:?} overtakes an open write");
  answer();
  let mut replies = Vec::new();
  for _ in 0..count {
    let reply = supervisor.recv_reply().await.expect("reply");
    replies.push((reply.request_id, reply.outcome));
  }
  replies
}

#[tokio::test]
async fn a_cancelled_or_timed_out_write_waits_for_the_reply_to_an_earlier_write() {
  let store = GatedStore::default();
  let mut supervisor = TokioTaskSupervisor::new(store.registry(), TokioDriver::new());
  let (_, first) = supervisor.spawn_request(request("write", "account-1"));
  let (_, cancelled) = supervisor.spawn_request(request("write", "account-2"));
  let limit = dilated(Duration::from_millis(1));
  let (_, late) = supervisor.spawn_request_with_timeout(request("write", "account-3"), limit);
  settle().await;
  assert!(supervisor.cancel(cancelled));

  let replies = replies_after(&mut supervisor, 3, || store.answer("write", "account-1")).await;
  let written = Ok(TokioPersistenceResponse::WriteMessages(Ok(vec![Ok(())])));
  assert_eq!(
    replies,
    [(first, written), (cancelled, Err(TokioDriverError::Cancelled)), (late, Err(TokioDriverError::TimedOut)),]
  );
}

#[tokio::test]
async fn a_shutdown_ends_the_open_writes_in_request_order_and_the_store_finishes_them() {
  let store = GatedStore::default();
  let shutdown = TokioDriverShutdown::new();
  let mut supervisor = TokioTaskSupervisor::new(store.registry(), TokioDriver::new().with_shutdown(shutdown.clone()));
  let (_, first) = supervisor.spawn_request(request("write", "account-1"));
  let (_, second) = supervisor.spawn_request(request("write", "account-2"));

  let replies = replies_after(&mut supervisor, 2, || shutdown.trigger()).await;
  assert_eq!(replies, [(first, Err(TokioDriverError::Shutdown)), (second, Err(TokioDriverError::Shutdown))]);
  let (_, rejected) = supervisor.spawn_request(request("write", "account-3"));
  let reply = supervisor.recv_reply().await.expect("reply");
  assert_eq!((reply.request_id, reply.outcome), (rejected, Err(TokioDriverError::Shutdown)));

  store.answer("write", "account-1");
  store.answer("write", "account-2");
  settle().await;
  assert_eq!(store.received(|call| call.is_finished), [true, true], "the store has two calls and ends both");
}

/// Takes `count` replies without the runtime of the supervisor.
fn replies_without_the_runtime(
  supervisor: &mut TokioTaskSupervisor<TokioPluginRegistry>,
  count: usize,
) -> Vec<(u64, Result<TokioPersistenceResponse, TokioDriverError>)> {
  let receiver = Builder::new_current_thread().enable_time().build().expect("runtime");
  receiver.block_on(async {
    let mut replies = Vec::new();
    while replies.len() < count {
      let reply = timeout(dilated(Duration::from_secs(5)), supervisor.recv_reply()).await;
      let reply = reply.unwrap_or_else(|_| panic!("{} of {count} replies arrived", replies.len())).expect("reply");
      replies.push((reply.request_id, reply.outcome));
    }
    let more = timeout(dilated(Duration::from_millis(20)), supervisor.recv_raw()).await;
    assert!(more.is_err(), "a second reply {more:?} arrived");
    replies
  })
}

#[test]
fn a_runtime_that_stops_ends_every_open_call_and_keeps_the_order_of_the_writes() {
  let runtime = Builder::new_multi_thread().worker_threads(3).enable_time().build().expect("runtime");
  let store = GatedStore::default();
  let mut supervisor = TokioTaskSupervisor::new(store.registry(), TokioDriver::new());
  let entered = runtime.enter();
  let mut writes: Vec<u64> =
    (0..50).map(|number| supervisor.spawn_request(request("write", &format!("account-{number}"))).1).collect();
  runtime.block_on(reached(|| store.received(|_| ()).len() == writes.len()));
  let release = store.block_next("write", "blocked");
  writes.push(supervisor.spawn_request(request("write", "blocked")).1);
  runtime.block_on(reached(|| store.has_reached_block()));
  writes.push(supervisor.spawn_request(request("write", "behind")).1);
  let state = supervisor.spawn_request(request("getState", "account-1")).1;
  drop(entered);
  runtime.shutdown_background();

  let replies = replies_without_the_runtime(&mut supervisor, writes.len() + 1);
  assert!(replies.iter().all(|(_, outcome)| *outcome == Err(TokioDriverError::RuntimeStopped)), "{replies:?}");
  let (states, ordered): (Vec<u64>, Vec<u64>) = replies.iter().map(|(id, _)| *id).partition(|id| *id == state);
  assert_eq!((states, ordered), (vec![state], writes));
  drop(release);
}

/// A worker that waits for a plugin runs no other task, and the other workers cannot take over every task from it.
/// With one worker, that shows each time.
#[test]
fn a_plugin_that_blocks_its_thread_holds_no_worker_of_the_runtime() {
  let runtime = Builder::new_multi_thread().worker_threads(1).enable_time().build().expect("runtime");
  let store = GatedStore::default();
  let mut supervisor = TokioTaskSupervisor::new(store.registry(), TokioDriver::new());
  // The test waits on a runtime of its own, so it also ends when a plugin holds the worker.
  let receiver = Builder::new_current_thread().enable_time().build().expect("runtime");
  let _entered = runtime.enter();
  for kind in ["write", "saveSnapshot", "getState"] {
    let release = store.block_next(kind, "account-1");
    let (_, id) = supervisor.spawn_request(request(kind, "account-1"));
    receiver.block_on(reached(|| store.has_reached_block()));
    assert!(supervisor.cancel(id));
    assert_eq!(replies_without_the_runtime(&mut supervisor, 1), [(id, Err(TokioDriverError::Cancelled))], "{kind}");
    drop(release);
  }
  // Not for a save. In Pekko its end waits for the block, as a message to the store (`SnapshotStore.scala:65-84`).
  for kind in ["write", "getState"] {
    let release = store.block_next(kind, "account-1");
    let limit = dilated(Duration::from_millis(20));
    let (_, id) = supervisor.spawn_request_with_timeout(request(kind, "account-1"), limit);
    assert_eq!(replies_without_the_runtime(&mut supervisor, 1), [(id, Err(TokioDriverError::TimedOut))], "{kind}");
    drop(release);
  }
}

#[test]
fn a_call_that_its_runtime_never_ran_ends_when_the_runtime_stops() {
  let runtime = Builder::new_current_thread().enable_time().build().expect("runtime");
  let handle = runtime.handle().clone();
  let store = GatedStore::default();
  let mut supervisor = TokioTaskSupervisor::new(store.registry(), TokioDriver::new());
  let _entered = handle.enter();
  let first = supervisor.spawn_request(request("write", "account-1")).1;
  drop(runtime);
  let second = supervisor.spawn_request(request("write", "account-2")).1;

  let stopped = Err(TokioDriverError::RuntimeStopped);
  let replies = replies_without_the_runtime(&mut supervisor, 2);
  assert_eq!(replies, [(first, stopped.clone()), (second, stopped)]);
  assert!(store.received(|_| ()).is_empty(), "no store has the calls");
}
