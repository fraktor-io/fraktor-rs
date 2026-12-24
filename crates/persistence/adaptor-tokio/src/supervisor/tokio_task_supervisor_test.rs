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
  future::{pending, ready, Future, Ready},
  pin::Pin,
  time::Duration,
};

use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult},
  PersistencePluginId,
};
use fraktor_persistence_testkit as _;
use tokio::{
  sync::{oneshot, watch},
  time::{sleep, Instant},
};

use crate::{
  driver::{TokioDriver, TokioDriverError, TokioDriverShutdown},
  TokioPluginRegistry,
};

use super::{
  await_supervised, Limits, PluginAnswer, TokioPersistenceRequest, TokioPersistenceResponse, TokioTaskSupervisor,
};

struct ReadyJournal;

impl JournalPort for ReadyJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    ready(Ok(vec![Ok(()); batches.len()]))
  }

  fn replay_messages<'a>(&'a self, _: &'a str, _: u64, _: u64, _: u64, _: RecoveryCallback) -> Self::ReplayFuture<'a> {
    ready(Ok(()))
  }

  fn delete_messages_to<'a>(&'a self, _persistence_id: &'a str, _to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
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

fn call_limit(call: Option<Duration>) -> Limits {
  Limits { call, requested: Instant::now(), recovery: None, replay_progress: None }
}

/// A call that the plugin has received, with the sender of its response.
fn started_call() -> (oneshot::Sender<Result<TokioPersistenceResponse, TokioDriverError>>, PluginAnswer) {
  let (start, started) = oneshot::channel();
  start.send(Instant::now()).expect("the receiver is open");
  let (respond, response) = oneshot::channel();
  (respond, PluginAnswer { started, response })
}

#[tokio::test]
async fn await_supervised_completes_answered_call_even_with_zero_timeout() {
  let (respond, answer) = started_call();
  respond.send(Ok(TokioPersistenceResponse::ReadHighestSequenceNr(Ok(42)))).expect("the receiver is open");
  let shutdown = TokioDriverShutdown::new();
  let (_cancel_tx, mut cancel_rx) = watch::channel(false);

  let outcome = await_supervised(answer, &shutdown, &mut cancel_rx, &call_limit(Some(Duration::ZERO))).await;
  assert_eq!(outcome, Ok(TokioPersistenceResponse::ReadHighestSequenceNr(Ok(42))));
}

#[tokio::test]
async fn await_supervised_times_out_open_call_with_zero_timeout() {
  let (_respond, answer) = started_call();
  let shutdown = TokioDriverShutdown::new();
  let (_cancel_tx, mut cancel_rx) = watch::channel(false);

  let outcome = await_supervised(answer, &shutdown, &mut cancel_rx, &call_limit(Some(Duration::ZERO))).await;
  assert_eq!(outcome, Err(TokioDriverError::TimedOut));
}

#[tokio::test]
async fn a_call_that_the_runtime_dropped_reports_the_stopped_runtime() {
  let (respond, answer) = started_call();
  drop(respond);
  let shutdown = TokioDriverShutdown::new();
  let (_cancel_tx, mut cancel_rx) = watch::channel(false);

  let outcome = await_supervised(answer, &shutdown, &mut cancel_rx, &call_limit(None)).await;
  assert_eq!(outcome, Err(TokioDriverError::RuntimeStopped));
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

struct PacedReplayJournal {
  /// Delays before emitting each event, and whether to finish after the last event (true) or stall (false).
  delays: Vec<Duration>,
  finish_after: Option<Duration>,
}

impl JournalPort for PacedReplayJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Pin<Box<dyn Future<Output = Result<(), JournalError>> + Send + 'a>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    ready(Ok(vec![Ok(()); batches.len()]))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    _: u64,
    _: u64,
    _: u64,
    mut recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let pid = persistence_id.to_owned();
    let delays = self.delays.clone();
    let finish_after = self.finish_after;
    Box::pin(async move {
      for (idx, delay) in delays.into_iter().enumerate() {
        sleep(delay).await;
        recovery_callback(JournalRecord {
          persistence_id: pid.clone(),
          sequence_nr: (idx + 1) as u64,
          payload: vec![(idx + 1) as u8],
          serializer_id: 1,
          manifest: String::new(),
          adapter_manifest: String::new(),
          writer_uuid: "w".into(),
          timestamp_millis: 0,
          tags: Vec::new(),
          deleted: false,
        })?;
      }
      match finish_after {
        | Some(tail) => {
          sleep(tail).await;
          Ok(())
        },
        | None => pending().await,
      }
    })
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, from_seq: u64) -> Self::HighestSeqNrFuture<'a> {
    ready(Ok(from_seq))
  }
}

#[tokio::test(start_paused = true)]
async fn replay_repeating_timer_resets_when_events_arrive_and_times_out_on_idle_interval() {
  // Case 1: events arrive at t=20s and t=40s, replay completes at t=50s (total > 30s, every interval saw an event).
  let j_id = PersistencePluginId::new("unit.paced.journal").expect("plugin id");
  let mut registry = TokioPluginRegistry::new();
  registry.register_journal(
    j_id.clone(),
    PacedReplayJournal {
      delays: vec![Duration::from_secs(20), Duration::from_secs(20)],
      finish_after: Some(Duration::from_secs(10)),
    },
  );
  registry.set_default_journal(j_id);

  let mut sup = TokioTaskSupervisor::new(registry, TokioDriver::new());
  sup.spawn_request(TokioPersistenceRequest::ReplayMessages {
    plugin_id: None,
    persistence_id: "p1".into(),
    session_id: 1,
    batch_id: 1,
    from_sequence_nr: 1,
    to_sequence_nr: 2,
    max: 2,
  });
  let reply = sup.recv_reply().await.expect("reply");
  let Ok(TokioPersistenceResponse::ReplayMessages(Ok(events))) = reply.outcome else {
    panic!("paced replay must succeed when events arrive each interval, got {:?}", reply.outcome);
  };
  assert_eq!(events.len(), 2);

  // Case 2: event arrives at t=20s then stalls -> survives t=30s tick, times out at t=60s tick.
  let j_id2 = PersistencePluginId::new("unit.stalled.journal").expect("plugin id");
  let mut registry2 = TokioPluginRegistry::new();
  registry2
    .register_journal(j_id2.clone(), PacedReplayJournal { delays: vec![Duration::from_secs(20)], finish_after: None });
  registry2.set_default_journal(j_id2);

  let start = Instant::now();
  let mut sup2 = TokioTaskSupervisor::new(registry2, TokioDriver::new());
  sup2.spawn_request(TokioPersistenceRequest::ReplayMessages {
    plugin_id: None,
    persistence_id: "p2".into(),
    session_id: 1,
    batch_id: 1,
    from_sequence_nr: 1,
    to_sequence_nr: 2,
    max: 2,
  });
  let reply2 = sup2.recv_reply().await.expect("reply");
  assert_eq!(reply2.outcome, Err(TokioDriverError::TimedOut));
  assert_eq!(start.elapsed(), Duration::from_secs(60));
}
