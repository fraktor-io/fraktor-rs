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

//! Unit regression tests for `TokioTaskSupervisor` zero-timeout priority and reply correlation.

use std::{
  future::{pending, ready, Ready},
  time::Duration,
};

use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalWriteBatch, ReplayRead, ReplayResult, WriteResult},
  PersistencePluginId,
};
use tokio::{spawn, sync::watch, task::yield_now};

use crate::{
  driver::{TokioDriver, TokioDriverError, TokioDriverShutdown},
  TokioPluginRegistry,
};

use super::{
  await_supervised, map_join_result, TokioPersistenceRequest, TokioPersistenceResponse, TokioTaskSupervisor,
};

struct ReadyJournal;

impl JournalPort for ReadyJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<ReplayResult>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    ready(Ok(vec![Ok(()); batches.len()]))
  }

  fn replay_messages<'a>(&'a self, _read: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    ready(Ok(Vec::new()))
  }

  fn delete_messages_to<'a>(&'a mut self, _persistence_id: &'a str, _to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    _persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    ready(Ok(from_sequence_nr))
  }
}

#[tokio::test]
async fn await_supervised_completes_ready_worker_even_with_zero_timeout() {
  let worker = spawn(async { TokioPersistenceResponse::ReadHighestSequenceNr(Ok(42)) });
  while !worker.is_finished() {
    yield_now().await;
  }
  let shutdown = TokioDriverShutdown::new();
  let (_cancel_tx, mut cancel_rx) = watch::channel(false);

  let outcome = await_supervised(worker, &shutdown, &mut cancel_rx, Some(Duration::ZERO)).await;
  assert_eq!(outcome, Ok(TokioPersistenceResponse::ReadHighestSequenceNr(Ok(42))));
}

#[tokio::test]
async fn await_supervised_times_out_pending_worker_with_zero_timeout() {
  let worker = spawn(pending::<TokioPersistenceResponse>());
  let shutdown = TokioDriverShutdown::new();
  let (_cancel_tx, mut cancel_rx) = watch::channel(false);

  let outcome = await_supervised(worker, &shutdown, &mut cancel_rx, Some(Duration::ZERO)).await;
  assert_eq!(outcome, Err(TokioDriverError::TimedOut));
}

#[tokio::test]
async fn a_worker_that_the_runtime_dropped_reports_the_stopped_runtime() {
  let worker = spawn(pending::<TokioPersistenceResponse>());
  worker.abort();
  assert_eq!(map_join_result(worker.await), Err(TokioDriverError::RuntimeStopped));
}

#[tokio::test]
async fn recv_reply_for_matches_target_request_and_buffers_earlier_replies() {
  let j_id = PersistencePluginId::new("unit.ready.journal").expect("plugin id");
  let mut registry = TokioPluginRegistry::new();
  registry.register_journal(j_id.clone(), ReadyJournal);
  registry.set_default_journal(j_id);

  let mut sup = TokioTaskSupervisor::new(registry, TokioDriver::new());
  let (s1, r1) = sup.spawn_request(TokioPersistenceRequest::ReadHighestSequenceNr {
    plugin_id: None,
    persistence_id: "p1".into(),
    from_sequence_nr: 11,
  });
  let (s2, r2) = sup.spawn_request(TokioPersistenceRequest::ReadHighestSequenceNr {
    plugin_id: None,
    persistence_id: "p2".into(),
    from_sequence_nr: 22,
  });

  let reply2 = sup.recv_reply_for(s2, r2).await.expect("reply for r2");
  assert_eq!((reply2.session_id, reply2.request_id), (s2, r2));
  assert_eq!(reply2.outcome, Ok(TokioPersistenceResponse::ReadHighestSequenceNr(Ok(22))));
  assert_eq!(sup.in_flight_count(), 1);
  assert!(sup.recv_reply_for(s2, r2).await.is_none(), "completed request must not wait again");

  let reply1 = sup.recv_reply().await.expect("buffered reply for r1");
  assert_eq!((reply1.session_id, reply1.request_id), (s1, r1));
  assert_eq!(reply1.outcome, Ok(TokioPersistenceResponse::ReadHighestSequenceNr(Ok(11))));
  assert_eq!(sup.in_flight_count(), 0);
}
