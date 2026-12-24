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

//! Port of Pekko v2.0.0 `OptionalSnapshotStoreSpec.scala`, `SnapshotStore.scala:45-160`,
//! and `snapshot-is-optional` (`reference.conf:190-207`, `Eventsourced.scala:698-715`).

use std::{
  future::{ready, Ready},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  event::EventClass,
  message::Message,
  pattern::circuit_breaker::{CircuitBreakerOpenException, CircuitBreakerSettings},
};
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup, PluginSettings},
  lifecycle::{PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor},
  snapshot::{
    protocol::{
      DeleteSnapshot, DeleteSnapshotFailure, DeleteSnapshotSuccess, DeleteSnapshots, DeleteSnapshotsResponse,
      LoadSnapshot, LoadSnapshotFailed, LoadSnapshotResult, SaveSnapshot, SaveSnapshotFailure, SaveSnapshotSuccess,
      SnapshotMetadata,
    },
    SnapshotStore, SnapshotStoreSettings,
  },
};
use fraktor_persistence_port::{
  journal::WriterUuid,
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
};
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec, test_kit::TestProbe};

const SNAPSHOT_STORE: &str = "test.snapshot-store";

#[derive(Clone, Default)]
struct RecordingSnapshotStore {
  state: Arc<Mutex<StoreInner>>,
}

#[derive(Default)]
struct StoreInner {
  records: Vec<SnapshotRecord>,
  fail_next_load: bool,
  fail_next_save: bool,
  fail_next_delete: bool,
  deleted_calls: Vec<(String, u64, Option<u64>)>,
  load_calls: usize,
}

impl RecordingSnapshotStore {
  fn new() -> Self {
    Self::default()
  }

  fn set_fail_load(&self, fail: bool) {
    self.state.lock().expect("lock").fail_next_load = fail;
  }

  fn set_fail_save(&self, fail: bool) {
    self.state.lock().expect("lock").fail_next_save = fail;
  }

  fn deleted_calls(&self) -> Vec<(String, u64, Option<u64>)> {
    self.state.lock().expect("lock").deleted_calls.clone()
  }

  fn load_calls(&self) -> usize {
    self.state.lock().expect("lock").load_calls
  }
}

impl SnapshotStorePort for RecordingSnapshotStore {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    let mut inner = self.state.lock().expect("lock");
    inner.load_calls += 1;
    if inner.fail_next_load {
      return ready(Err(SnapshotError::Unavailable("load boom".into())));
    }
    let found = inner
      .records
      .iter()
      .filter(|record| {
        record.persistence_id == persistence_id && criteria.matches(record.sequence_nr, record.timestamp_millis)
      })
      .max_by_key(|record| (record.sequence_nr, record.timestamp_millis))
      .cloned();
    ready(Ok(found))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let mut inner = self.state.lock().expect("lock");
    if inner.fail_next_save {
      return ready(Err(SnapshotError::Unavailable("save boom".into())));
    }
    inner.records.push(snapshot);
    ready(Ok(()))
  }

  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    let mut inner = self.state.lock().expect("lock");
    inner.deleted_calls.push((persistence_id.to_owned(), sequence_nr, timestamp_millis));
    if inner.fail_next_delete {
      return ready(Err(SnapshotError::Unavailable("delete boom".into())));
    }
    inner.records.retain(|record| {
      !(record.persistence_id == persistence_id
        && record.sequence_nr == sequence_nr
        && timestamp_millis.is_none_or(|ts| record.timestamp_millis == ts))
    });
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    let mut inner = self.state.lock().expect("lock");
    if inner.fail_next_delete {
      return ready(Err(SnapshotError::Unavailable("delete-many boom".into())));
    }
    inner.records.retain(|record| {
      !(record.persistence_id == persistence_id && criteria.matches(record.sequence_nr, record.timestamp_millis))
    });
    ready(Ok(()))
  }
}

// OptionalSnapshotStoreSpec: initialize properly in absence of configured snapshot store,
// load returns None, save/delete fail with "No snapshot store configured!"
#[test]
fn no_snapshot_store_is_default_and_handles_load_save_delete() {
  let mut spec =
    FraktorSpec::with_setup("OptionalSnapshotStoreSpec", ActorSystemSetup::empty().with_setup(PersistenceSetup::new()));
  let persistence = Persistence::get(&spec.system().downgrade()).expect("persistence extension");
  let warning = EventFilter::warning().start("No default snapshot store configured!").with_occurrences(1);
  let store = spec.intercept(&warning, |_| persistence.snapshot_store_for("").expect("no-snapshot-store actor"));

  let mut probe = TestProbe::new(spec.system_mut());
  store.tell(
    LoadSnapshot { persistence_id: "p1".into(), criteria: SnapshotSelection::latest(), to_sequence_nr: 10 },
    probe.ref_handle(),
  );
  let loaded = probe.expect_msg_type::<LoadSnapshotResult>();
  assert!(loaded.snapshot.is_none());
  assert_eq!(loaded.to_sequence_nr, 10);

  let metadata = SnapshotMetadata { persistence_id: "p1".into(), sequence_nr: 1, timestamp_millis: 0 };
  store
    .tell(SaveSnapshot { metadata: metadata.clone(), snapshot: Message::new("snap".to_owned()) }, probe.ref_handle());
  let failed = probe.expect_msg_type::<SaveSnapshotFailure>();
  assert!(failed.cause.to_string().contains("No snapshot store configured"), "unexpected cause: {}", failed.cause);

  store.tell(DeleteSnapshot { metadata }, probe.ref_handle());
  let deleted_err = probe.expect_msg_type::<DeleteSnapshotFailure>();
  assert!(deleted_err.cause.to_string().contains("No snapshot store configured"));

  store
    .tell(DeleteSnapshots { persistence_id: "p1".into(), criteria: SnapshotSelection::latest() }, probe.ref_handle());
  let deleted_many = probe.expect_msg_type::<DeleteSnapshotsResponse>();
  match deleted_many {
    | DeleteSnapshotsResponse::Failure { cause, .. } => {
      assert!(cause.to_string().contains("No snapshot store configured"));
    },
    | DeleteSnapshotsResponse::Success { .. } => panic!("expected DeleteSnapshotsResponse::Failure"),
  }
}

// SnapshotStore: save, load with to_sequence_nr & None criteria, delete, cleanup on save failure,
// and circuit breaker fast-fail when open.
#[test]
fn snapshot_store_handles_operations_cleanup_and_circuit_breaker() {
  let backend = RecordingSnapshotStore::new();
  let backend_for_plugin = backend.clone();
  let settings = SnapshotStoreSettings::new().with_circuit_breaker(CircuitBreakerSettings::new(
    2,
    Duration::from_secs(5),
    Duration::from_secs(60),
  ));
  let plugin = PluginSettings::new(move |_, _| {
    let backend = backend_for_plugin.clone();
    Ok(SnapshotStore::props(move || backend.clone()))
  })
  .with_snapshot_store(settings);
  let setup = PersistenceSetup::new()
    .with_plugin(SNAPSHOT_STORE, plugin)
    .with_default_snapshot_store(SNAPSHOT_STORE)
    .with_published_plugin_commands();
  let mut spec = FraktorSpec::with_setup("SnapshotStoreSpec", ActorSystemSetup::empty().with_setup(setup));
  let persistence = Persistence::get(&spec.system().downgrade()).expect("persistence extension");
  let store = persistence.snapshot_store_for("").expect("snapshot store");
  let mut probe = TestProbe::new(spec.system_mut());

  // 1. Save a snapshot and load it back.
  let meta = SnapshotMetadata { persistence_id: "p1".into(), sequence_nr: 5, timestamp_millis: 0 };
  store.tell(SaveSnapshot { metadata: meta, snapshot: Message::new(b"state-5".to_vec()) }, probe.ref_handle());
  let saved = probe.expect_msg_type::<SaveSnapshotSuccess>();
  assert_eq!(saved.metadata.sequence_nr, 5);

  // None criteria bypasses backend load_snapshot completely.
  store.tell(
    LoadSnapshot { persistence_id: "p1".into(), criteria: SnapshotSelection::none(), to_sequence_nr: 10 },
    probe.ref_handle(),
  );
  let none_loaded = probe.expect_msg_type::<LoadSnapshotResult>();
  assert!(none_loaded.snapshot.is_none());
  assert_eq!(backend.load_calls(), 0);

  // Normal load respects to_sequence_nr upper bound.
  store.tell(
    LoadSnapshot { persistence_id: "p1".into(), criteria: SnapshotSelection::latest(), to_sequence_nr: 4 },
    probe.ref_handle(),
  );
  assert!(probe.expect_msg_type::<LoadSnapshotResult>().snapshot.is_none());
  assert_eq!(backend.load_calls(), 1);

  store.tell(
    LoadSnapshot { persistence_id: "p1".into(), criteria: SnapshotSelection::latest(), to_sequence_nr: 10 },
    probe.ref_handle(),
  );
  let loaded = probe.expect_msg_type::<LoadSnapshotResult>();
  let selected = loaded.snapshot.expect("snapshot at seq 5");
  assert_eq!(selected.metadata.sequence_nr, 5);
  assert_eq!(selected.snapshot.downcast_ref::<Vec<u8>>().map(Vec::as_slice), Some(b"state-5".as_slice()));

  // 2. DeleteSnapshot publishes command to EventStream when publish-plugin-commands is on.
  let mut events = TestProbe::new(spec.system_mut());
  spec.system().event_stream().subscribe(Some(events.ref_handle()), EventClass::of::<DeleteSnapshot>());
  let delete_cmd = DeleteSnapshot { metadata: saved.metadata };
  store.tell(delete_cmd.clone(), probe.ref_handle());
  let deleted = probe.expect_msg_type::<DeleteSnapshotSuccess>();
  assert_eq!(deleted.metadata.sequence_nr, 5);
  assert_eq!(events.expect_msg_type::<DeleteSnapshot>(), delete_cmd);

  // 3. Failed save triggers cleanup delete_snapshot(..., None) and counts toward circuit breaker.
  backend.set_fail_save(true);
  let fail_meta = SnapshotMetadata { persistence_id: "p1".into(), sequence_nr: 6, timestamp_millis: 0 };
  store.tell(SaveSnapshot { metadata: fail_meta, snapshot: Message::new(b"state-6".to_vec()) }, probe.ref_handle());
  let _save_err = probe.expect_msg_type::<SaveSnapshotFailure>();
  // Wait for cleanup delete call by sending another operation through the same actor.
  backend.set_fail_load(true);
  store.tell(
    LoadSnapshot { persistence_id: "p1".into(), criteria: SnapshotSelection::latest(), to_sequence_nr: 10 },
    probe.ref_handle(),
  );
  let _load_err = probe.expect_msg_type::<LoadSnapshotFailed>();
  assert!(backend.deleted_calls().iter().any(|(pid, seq, ts)| pid == "p1" && *seq == 6 && ts.is_none()));

  // 4. Circuit breaker is now open (2 failures: failed save + failed load); next load fails fast.
  let calls_before = backend.load_calls();
  store.tell(
    LoadSnapshot { persistence_id: "p1".into(), criteria: SnapshotSelection::latest(), to_sequence_nr: 10 },
    probe.ref_handle(),
  );
  let open_err = probe.expect_msg_type::<LoadSnapshotFailed>();
  assert!(
    open_err.cause.downcast_ref::<CircuitBreakerOpenException>().is_some(),
    "expected open breaker: {:?}",
    open_err.cause
  );
  assert_eq!(backend.load_calls(), calls_before);
}

// snapshot-is-optional = true falls back to event replay on snapshot load failure
#[test]
fn snapshot_is_optional_falls_back_to_event_replay_on_load_failure() {
  let writer = WriterUuid::new("writer-1").expect("writer");

  let mut strict_config = PersistenceConfig::new("strict-1".into());
  strict_config.snapshot_is_optional = false;
  let mut strict: PersistentActor<()> = PersistentActor::new(strict_config, writer.clone());
  let (_, start_cmds) = strict.start();
  let session_id = match start_cmds.first() {
    | Some(PersistenceCommand::LoadSnapshot { session_id, .. }) => *session_id,
    | other => panic!("expected LoadSnapshot, got {other:?}"),
  };
  let (outcomes, commands) = strict.on_snapshot_loaded(session_id, Err(SnapshotError::Unavailable("corrupt".into())));
  assert!(matches!(outcomes.as_slice(), [PersistenceOutcome::SnapshotLoadFailed(_)]));
  assert!(matches!(commands.as_slice(), [PersistenceCommand::StopActor]));

  let mut optional_config = PersistenceConfig::new("optional-1".into());
  optional_config.snapshot_is_optional = true;
  let mut optional: PersistentActor<()> = PersistentActor::new(optional_config, writer);
  let (_, start_cmds) = optional.start();
  let session_id = match start_cmds.first() {
    | Some(PersistenceCommand::LoadSnapshot { session_id, .. }) => *session_id,
    | other => panic!("expected LoadSnapshot, got {other:?}"),
  };
  let (outcomes, commands) = optional.on_snapshot_loaded(session_id, Err(SnapshotError::Unavailable("corrupt".into())));
  assert!(outcomes.is_empty());
  assert!(matches!(commands.as_slice(), [PersistenceCommand::ReadHighestSequenceNr { .. }]));
}
