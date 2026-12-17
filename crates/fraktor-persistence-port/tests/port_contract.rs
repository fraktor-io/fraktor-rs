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

//! Contract tests for `fraktor-persistence-port`.

use std::sync::{Arc, Mutex};

use fraktor_persistence_port::{
  DurableStateError, DurableStateRecord, DurableStateStorePort, JournalError, JournalPort, JournalRecord,
  JournalWriteBatch, PersistencePluginId, PersistencePluginRegistry, PortCompletion, ReadJournalChange,
  ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort, SnapshotError, SnapshotRecord,
  SnapshotSelection, SnapshotStorePort,
};

struct StubPlugins;

impl JournalPort for StubPlugins {
  fn write_messages(
    &self,
    batches: Vec<JournalWriteBatch>,
    completion: PortCompletion<Result<Vec<Result<(), JournalError>>, JournalError>>,
  ) {
    let outcomes = batches
      .into_iter()
      .map(|batch| if batch.is_empty() { Err(JournalError::Rejected("empty".into())) } else { Ok(()) })
      .collect();
    completion.complete(Ok(outcomes));
  }

  fn replay_messages(
    &self,
    _: &str,
    _: u64,
    _: u64,
    _: u64,
    cb: PortCompletion<Result<Vec<JournalRecord>, JournalError>>,
  ) {
    cb.complete(Ok(Vec::new()));
  }

  fn delete_messages_to(&self, _: &str, _: u64, cb: PortCompletion<Result<(), JournalError>>) {
    cb.complete(Ok(()));
  }

  fn read_highest_sequence_nr(&self, _: &str, from: u64, cb: PortCompletion<Result<u64, JournalError>>) {
    cb.complete(Ok(from));
  }
}

impl SnapshotStorePort for StubPlugins {
  fn load_snapshot(
    &self,
    id: &str,
    c: SnapshotSelection,
    cb: PortCompletion<Result<Option<SnapshotRecord>, SnapshotError>>,
  ) {
    let loaded = c.matches(5, 500).then(|| SnapshotRecord {
      persistence_id: id.to_owned(),
      sequence_nr: 5,
      timestamp_millis: 500,
      payload: vec![9],
      serializer_id: 1,
      manifest: String::from("snap"),
    });
    cb.complete(Ok(loaded));
  }

  fn save_snapshot(&self, _: SnapshotRecord, cb: PortCompletion<Result<(), SnapshotError>>) {
    cb.complete(Ok(()));
  }

  fn delete_snapshot(&self, _: &str, _: u64, _: Option<u64>, cb: PortCompletion<Result<(), SnapshotError>>) {
    cb.complete(Ok(()));
  }

  fn delete_snapshots(&self, _: &str, _: SnapshotSelection, cb: PortCompletion<Result<(), SnapshotError>>) {
    cb.complete(Ok(()));
  }
}

impl DurableStateStorePort for StubPlugins {
  fn get_object(&self, _: &str, cb: PortCompletion<Result<Option<DurableStateRecord>, DurableStateError>>) {
    cb.complete(Ok(None));
  }

  fn upsert_object(&self, record: DurableStateRecord, cb: PortCompletion<Result<(), DurableStateError>>) {
    let res =
      if record.revision == 0 { Err(DurableStateError::RevisionConflict { expected: 1, actual: 0 }) } else { Ok(()) };
    cb.complete(res);
  }

  fn delete_object(&self, _: &str, _: Option<u64>, cb: PortCompletion<Result<(), DurableStateError>>) {
    cb.complete(Ok(()));
  }
}

impl ReadJournalPort for StubPlugins {
  fn events_by_persistence_id(
    &self,
    _: &str,
    _: u64,
    _: u64,
    _: usize,
    cb: PortCompletion<Result<Vec<ReadJournalEnvelope>, ReadJournalError>>,
  ) {
    cb.complete(Ok(Vec::new()));
  }

  fn events_by_tag(
    &self,
    _: &str,
    _: &ReadJournalOffset,
    _: usize,
    cb: PortCompletion<Result<Vec<ReadJournalEnvelope>, ReadJournalError>>,
  ) {
    cb.complete(Ok(Vec::new()));
  }

  fn persistence_ids(&self, _: Option<&str>, _: usize, cb: PortCompletion<Result<Vec<String>, ReadJournalError>>) {
    cb.complete(Ok(Vec::new()));
  }

  fn durable_state_changes(
    &self,
    tag: &str,
    offset: &ReadJournalOffset,
    _: usize,
    cb: PortCompletion<Result<Vec<ReadJournalChange>, ReadJournalError>>,
  ) {
    cb.complete(Ok(vec![ReadJournalChange {
      offset: offset.clone(),
      persistence_id: String::from("p-1"),
      revision: 2,
      payload: Some(vec![8]),
      serializer_id: 2,
      manifest: String::from("state"),
      tag: tag.to_owned(),
      timestamp_millis: 400,
    }]));
  }
}

struct StubRegistry {
  id: PersistencePluginId,
  plugin: StubPlugins,
}

impl PersistencePluginRegistry for StubRegistry {
  fn journal(&self, id: &PersistencePluginId) -> Option<&dyn JournalPort> {
    (id == &self.id).then_some(&self.plugin)
  }

  fn snapshot_store(&self, id: &PersistencePluginId) -> Option<&dyn SnapshotStorePort> {
    (id == &self.id).then_some(&self.plugin)
  }

  fn durable_state_store(&self, id: &PersistencePluginId) -> Option<&dyn DurableStateStorePort> {
    (id == &self.id).then_some(&self.plugin)
  }

  fn read_journal(&self, id: &PersistencePluginId) -> Option<&dyn ReadJournalPort> {
    (id == &self.id).then_some(&self.plugin)
  }

  fn default_journal_id(&self) -> Option<&PersistencePluginId> {
    Some(&self.id)
  }
}

fn capture<T: Send + 'static>() -> (Arc<Mutex<Option<T>>>, PortCompletion<T>) {
  let slot = Arc::new(Mutex::new(None));
  let cb = Arc::clone(&slot);
  (slot, PortCompletion::new(move |value| *cb.lock().expect("lock") = Some(value)))
}

fn assert_send_sync_static<T: Send + Sync + 'static + ?Sized>() {}

#[test]
fn plugin_id_normalizes_and_validates() {
  let a = PersistencePluginId::new("  Fraktor.Persistence.InMem  ").expect("valid");
  let b = PersistencePluginId::new("fraktor.persistence.inmem").expect("valid");
  assert_eq!(a, b);
  assert_eq!(a.as_str(), "fraktor.persistence.inmem");
  assert_eq!((a.as_ref(), a.to_string().as_str()), ("fraktor.persistence.inmem", "fraktor.persistence.inmem"));
  assert!(PersistencePluginId::new("").is_none() && PersistencePluginId::new("   ").is_none());
  assert!(PersistencePluginId::new("bad plugin").is_none() && PersistencePluginId::new("bad\x00id").is_none());
}

#[test]
fn completion_and_trait_objects_satisfy_contracts() {
  assert_send_sync_static::<dyn JournalPort>();
  assert_send_sync_static::<dyn SnapshotStorePort>();
  assert_send_sync_static::<dyn DurableStateStorePort>();
  assert_send_sync_static::<dyn ReadJournalPort>();
  assert_send_sync_static::<dyn PersistencePluginRegistry>();

  let id = PersistencePluginId::new("fraktor.persistence.inmem").expect("valid");
  let registry: Box<dyn PersistencePluginRegistry> = Box::new(StubRegistry { id: id.clone(), plugin: StubPlugins });
  assert_eq!(registry.default_journal_id(), Some(&id));

  let (w_slot, w_cb) = capture();
  assert_eq!(format!("{w_cb:?}"), "PortCompletion(..)");
  let batch = JournalWriteBatch::new(String::from("p-1"), Vec::new());
  assert!(batch.is_empty() && batch.persistence_id() == "p-1" && batch.lowest_sequence_nr().is_none());
  registry.journal(&id).expect("journal").write_messages(vec![batch], w_cb);
  let outcomes = w_slot.lock().expect("lock").take().expect("done").expect("ok");
  assert!(outcomes[0].as_ref().expect_err("rejected").is_rejected());

  let (s_slot, s_cb) = capture();
  registry.snapshot_store(&id).expect("snapshot").load_snapshot("p-1", SnapshotSelection::latest(), s_cb);
  assert_eq!(s_slot.lock().expect("lock").take().expect("done").expect("ok").expect("snap").sequence_nr, 5);

  let (d_slot, d_cb) = capture();
  registry.durable_state_store(&id).expect("durable").upsert_object(
    DurableStateRecord {
      persistence_id: String::from("p-1"),
      revision: 0,
      payload: vec![1],
      serializer_id: 1,
      manifest: String::new(),
      tag: String::from("orders"),
      timestamp_millis: 1,
    },
    d_cb,
  );
  assert!(d_slot.lock().expect("lock").take().expect("done").expect_err("conflict").is_revision_conflict());

  let (q_slot, q_cb) = capture();
  registry.read_journal(&id).expect("read").durable_state_changes("orders", &ReadJournalOffset::NoOffset, 10, q_cb);
  assert_eq!(q_slot.lock().expect("lock").take().expect("done").expect("ok")[0].tag, "orders");
}

#[test]
fn selection_and_errors_match_specifications() {
  assert!(SnapshotSelection::latest().matches(0, 0) && !SnapshotSelection::none().matches(0, 0));
  assert!(JournalError::InvalidSequence { expected_min: 2, actual: 1 }.to_string().contains("expected >= 2"));
  assert!(SnapshotError::Rejected("quota".into()).is_rejected());
  assert!(DurableStateError::RevisionConflict { expected: 3, actual: 2 }.is_revision_conflict());
  assert!(ReadJournalError::UnsupportedQuery("tag".into()).to_string().contains("tag"));
  assert_eq!(ReadJournalOffset::default(), ReadJournalOffset::NoOffset);

  let rec = |sequence_nr| JournalRecord {
    persistence_id: String::from("p-1"),
    sequence_nr,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: String::new(),
    writer_uuid: String::new(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  };
  let unsorted = JournalWriteBatch::new(String::from("p-1"), vec![rec(5), rec(2), rec(4)]);
  assert_eq!((unsorted.lowest_sequence_nr(), unsorted.highest_sequence_nr()), (Some(2), Some(5)));
}
