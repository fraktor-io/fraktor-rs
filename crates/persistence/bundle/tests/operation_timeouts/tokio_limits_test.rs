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

//! Default limits of the Tokio driver and the task supervisor, on Tokio's paused clock.

use std::time::Duration;

use fraktor_persistence::TokioPersistenceBundle;
use fraktor_persistence_adaptor_tokio::{
  driver::TokioDriverError,
  supervisor::{TokioPersistenceRequest, TokioPersistenceResponse, TokioTaskSupervisor},
  TokioPluginRegistry,
};
use fraktor_persistence_domain::effector::EffectorPhase;
use fraktor_persistence_kernel::{
  lifecycle::{PersistenceCommand, PersistenceConfig, PersistentActor},
  OperationTimeout, OperationTimeouts,
};
use fraktor_persistence_port::{
  durable_state::DurableStateRecord,
  journal::{JournalWriteBatch, WriterUuid},
  snapshot::{SnapshotError, SnapshotSelection},
};
use tokio::time::{timeout, Instant};

use crate::silent_store::{event, plugin_id, snapshot, Call, SilentStore};

/// Longer than every default limit. The clock is paused, so the wait costs no time.
const GIVE_UP: Duration = Duration::from_secs(600);

pub(crate) fn registry(store: &SilentStore) -> TokioPluginRegistry {
  let mut registry = TokioPersistenceBundle::plugin_registry();
  registry.register_journal(plugin_id(), store.clone());
  registry.set_default_journal(plugin_id());
  registry.register_snapshot_store(plugin_id(), store.clone());
  registry.set_default_snapshot_store(plugin_id());
  registry.register_durable_state_store(plugin_id(), store.clone());
  registry.set_default_durable_state_store(plugin_id());
  registry
}

/// Recovers an actor, persists one event and saves one snapshot through the supervisor. Returns the actor
/// when a call times out.
pub(crate) async fn run_actor(store: &SilentStore, persistence_id: &str) -> PersistentActor<String> {
  let driver = TokioPersistenceBundle::tokio_driver();
  let mut supervisor = TokioPersistenceBundle::task_supervisor(registry(store), driver);
  let config = PersistenceConfig::new(persistence_id.into());
  let writer = WriterUuid::new("writer").expect("a writer");
  let mut actor = TokioPersistenceBundle::persistent_actor::<String>(config.clone(), writer);
  let mut commands = actor.start().1;
  while let Some(command) = commands.pop() {
    let (session_id, batch_id) = attempt(&command);
    let reply = TokioPersistenceBundle::dispatch_supervised(&mut supervisor, &config, command).await;
    match reply.expect("a storage command").outcome {
      | Err(TokioDriverError::TimedOut) if batch_id == SNAPSHOT_SAVE => {
        let failure = Err(SnapshotError::Unavailable("timed out".into()));
        assert_eq!(actor.on_snapshot_saved(session_id, 1, failure, false).1, Vec::new());
        return actor;
      },
      | Err(TokioDriverError::TimedOut) => {
        drop(actor.on_timeout(session_id, batch_id));
        return actor;
      },
      | Ok(TokioPersistenceResponse::LoadSnapshot(loaded)) => {
        commands.extend(actor.on_snapshot_loaded(session_id, loaded).1);
        commands.extend(actor.accept_snapshot(true));
      },
      | Ok(TokioPersistenceResponse::ReadHighestSequenceNr(highest)) => {
        commands.extend(actor.on_highest_sequence_nr(session_id, highest).1);
      },
      | Ok(TokioPersistenceResponse::ReplayMessages(page)) => {
        commands.extend(actor.on_replay_page(session_id, batch_id, page).1);
        commands.extend(actor.ack_replay_batch(session_id, batch_id));
        if commands.is_empty() {
          commands
            .push(actor.persist(vec![event(persistence_id)]).expect("a recovered actor").expect("a write command"));
        }
      },
      | Ok(TokioPersistenceResponse::WriteMessages(written)) => {
        commands.extend(actor.on_write_result(session_id, batch_id, written).1);
        commands.push(PersistenceCommand::SaveSnapshot { session_id, record: snapshot(persistence_id) });
      },
      | other => panic!("unexpected end {other:?}"),
    }
  }
  panic!("no call timed out");
}

/// A snapshot save has no batch ID.
const SNAPSHOT_SAVE: u64 = u64::MAX;

fn attempt(command: &PersistenceCommand) -> (u64, u64) {
  match command {
    | PersistenceCommand::LoadSnapshot { session_id, batch_id, .. }
    | PersistenceCommand::ReadHighestSequenceNr { session_id, batch_id, .. }
    | PersistenceCommand::ReplayPage { session_id, batch_id, .. }
    | PersistenceCommand::WriteBatch { session_id, batch_id, .. } => (*session_id, *batch_id),
    | PersistenceCommand::SaveSnapshot { session_id, .. } => (*session_id, SNAPSHOT_SAVE),
    | other => panic!("unexpected command {other:?}"),
  }
}

#[tokio::test(start_paused = true)]
async fn a_recovery_stops_the_actor_after_the_default_limit_of_the_silent_call() {
  for (call, seconds) in [(Call::LoadSnapshot, 20), (Call::ReadHighest, 10), (Call::Replay, 30)] {
    let store = SilentStore::default();
    store.silence(call, "orders");
    let started = Instant::now();
    let actor = timeout(GIVE_UP, run_actor(&store, "orders")).await;
    let actor = actor.unwrap_or_else(|_| panic!("{call:?} waits without a limit"));
    assert_eq!(started.elapsed(), Duration::from_secs(seconds), "{call:?}");
    assert_eq!(actor.phase(), EffectorPhase::Stopped, "{call:?}");
  }
}

/// The supervised request that makes `call` for `id`.
pub(crate) fn request(call: Call, id: &str) -> TokioPersistenceRequest {
  let (plugin_id, persistence_id) = (None, id.to_owned());
  match call {
    | Call::LoadSnapshot => {
      TokioPersistenceRequest::LoadSnapshot { plugin_id, persistence_id, selection: SnapshotSelection::latest() }
    },
    | Call::SaveSnapshot => TokioPersistenceRequest::SaveSnapshot { plugin_id, snapshot: snapshot(id) },
    | Call::ReadHighest => {
      TokioPersistenceRequest::ReadHighestSequenceNr { plugin_id, persistence_id, from_sequence_nr: 0 }
    },
    | Call::Replay => TokioPersistenceRequest::ReplayMessages {
      plugin_id,
      persistence_id,
      session_id: 1,
      batch_id: 1,
      from_sequence_nr: 1,
      to_sequence_nr: 1,
      max: 1,
    },
    | Call::Write => {
      let batch = JournalWriteBatch::new(persistence_id, vec![event(id)]).expect("batch");
      TokioPersistenceRequest::WriteMessages { plugin_id, batches: vec![batch] }
    },
    | Call::GetState => TokioPersistenceRequest::GetObject { plugin_id, persistence_id },
    | Call::UpsertState => TokioPersistenceRequest::UpsertObject { plugin_id, record: state(id) },
    | Call::DeleteEvents => TokioPersistenceRequest::DeleteMessagesTo { plugin_id, persistence_id, to_sequence_nr: 1 },
    | Call::DeleteSnapshot => {
      TokioPersistenceRequest::DeleteSnapshot { plugin_id, persistence_id, sequence_nr: 1, timestamp_millis: None }
    },
    | Call::DeleteSnapshots => {
      TokioPersistenceRequest::DeleteSnapshots { plugin_id, persistence_id, selection: SnapshotSelection::latest() }
    },
    | Call::DeleteState => TokioPersistenceRequest::DeleteObject { plugin_id, persistence_id, expected_revision: None },
  }
}

fn state(id: &str) -> DurableStateRecord {
  DurableStateRecord {
    persistence_id: id.into(),
    revision: 1,
    payload: vec![1],
    serializer_id: 3,
    manifest: "state".into(),
    tag: "orders".into(),
    timestamp_millis: 1,
  }
}

#[tokio::test(start_paused = true)]
async fn every_supervised_call_has_the_default_limit_of_its_kind() {
  let cases = [
    (Call::LoadSnapshot, Some(20)),
    (Call::SaveSnapshot, Some(20)),
    (Call::DeleteSnapshot, Some(20)),
    (Call::DeleteSnapshots, Some(20)),
    (Call::ReadHighest, Some(10)),
    (Call::Write, Some(10)),
    (Call::DeleteEvents, Some(10)),
    (Call::Replay, Some(30)),
    (Call::GetState, Some(30)),
    (Call::UpsertState, None),
    (Call::DeleteState, None),
  ];
  for (call, seconds) in cases {
    let store = SilentStore::default();
    store.silence(call, "orders");
    let mut supervisor =
      TokioPersistenceBundle::task_supervisor(registry(&store), TokioPersistenceBundle::tokio_driver());
    let started = Instant::now();
    let (session, id) = supervisor.spawn_request(request(call, "orders"));
    let reply = timeout(GIVE_UP, supervisor.recv_reply_for(session, id)).await;
    match seconds {
      | Some(seconds) => {
        assert_eq!(reply.expect("an end").expect("a reply").outcome, Err(TokioDriverError::TimedOut), "{call:?}");
        assert_eq!(started.elapsed(), Duration::from_secs(seconds), "{call:?}");
      },
      | None => assert!(reply.is_err(), "Pekko does not limit {call:?}"),
    }
  }
}

/// The time after which `call` ends, or `None` when it never ends.
async fn end_of(
  call: Call,
  configure: impl FnOnce(TokioPluginRegistry) -> TokioTaskSupervisor<TokioPluginRegistry>,
) -> Option<Duration> {
  let store = SilentStore::default();
  store.silence(call, "orders");
  let mut supervisor = configure(registry(&store));
  let started = Instant::now();
  let (session, id) = supervisor.spawn_request(request(call, "orders"));
  let reply = timeout(GIVE_UP, supervisor.recv_reply_for(session, id)).await.ok()?;
  assert_eq!(reply.expect("a reply").outcome, Err(TokioDriverError::TimedOut), "{call:?}");
  Some(started.elapsed())
}

#[tokio::test(start_paused = true)]
async fn the_replay_limit_also_ends_the_other_calls_of_a_recovery() {
  let short = OperationTimeout::After(Duration::from_secs(5));
  let timeouts = OperationTimeouts { replay: short, ..OperationTimeouts::default() };
  for (call, seconds) in [(Call::LoadSnapshot, 5), (Call::ReadHighest, 5), (Call::Replay, 5), (Call::Write, 10)] {
    let end = end_of(call, |registry| {
      TokioPersistenceBundle::task_supervisor(registry, TokioPersistenceBundle::tokio_driver()).with_timeouts(timeouts)
    });
    assert_eq!(end.await, Some(Duration::from_secs(seconds)), "{call:?}");
  }
}

#[tokio::test(start_paused = true)]
async fn the_timeout_of_the_driver_replaces_the_limit_of_every_call() {
  let limit = Duration::from_secs(40);
  for call in [Call::LoadSnapshot, Call::Write, Call::UpsertState] {
    let end = end_of(call, |registry| {
      TokioPersistenceBundle::task_supervisor(registry, TokioPersistenceBundle::tokio_driver_with_timeout(limit))
    });
    assert_eq!(end.await, Some(limit), "{call:?}");
  }
}

#[tokio::test(start_paused = true)]
async fn a_call_waits_without_a_limit_only_when_the_configuration_says_so() {
  let no_limits = OperationTimeouts::uniform(OperationTimeout::Unlimited);
  for call in [Call::LoadSnapshot, Call::ReadHighest, Call::Replay, Call::Write, Call::GetState] {
    let end = end_of(call, |registry| {
      TokioPersistenceBundle::task_supervisor(registry, TokioPersistenceBundle::tokio_driver()).with_timeouts(no_limits)
    });
    assert_eq!(end.await, None, "{call:?}");
  }
}
