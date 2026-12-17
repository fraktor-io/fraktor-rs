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

fn sample_record(id: &str, sequence_nr: u64) -> JournalRecord {
  JournalRecord {
    persistence_id: id.to_owned(),
    sequence_nr,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: String::new(),
    writer_uuid: String::new(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

impl JournalPort for StubPlugins {
  fn write_messages(
    &self,
    batches: Vec<JournalWriteBatch>,
    cb: PortCompletion<Result<Vec<Result<(), JournalError>>, JournalError>>,
  ) {
    let out = batches
      .into_iter()
      .map(|b| if b.is_empty() { Err(JournalError::Rejected("empty".into())) } else { Ok(()) })
      .collect();
    cb.complete(Ok(out));
  }

  fn replay_messages(
    &self,
    _: &str,
    _: u64,
    _: u64,
    _: u64,
    mut on_record: Box<dyn FnMut(JournalRecord) + Send + 'static>,
    cb: PortCompletion<Result<(), JournalError>>,
  ) {
    on_record(sample_record("p-1", 1));
    cb.complete(Err(JournalError::IoFailure("read error".into())));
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
    _: &str,
    _: SnapshotSelection,
    cb: PortCompletion<Result<Option<SnapshotRecord>, SnapshotError>>,
  ) {
    cb.complete(Ok(None));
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
  fn get_object(&self, _: &str, cb: PortCompletion<Result<(Option<DurableStateRecord>, u64), DurableStateError>>) {
    cb.complete(Ok((None, 2)));
  }

  fn upsert_object(&self, r: DurableStateRecord, cb: PortCompletion<Result<(), DurableStateError>>) {
    cb.complete(if r.revision == 0 {
      Err(DurableStateError::RevisionConflict { expected: 1, actual: 0 })
    } else {
      Ok(())
    });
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
    _: &str,
    _: &ReadJournalOffset,
    _: usize,
    cb: PortCompletion<Result<Vec<ReadJournalChange>, ReadJournalError>>,
  ) {
    cb.complete(Ok(Vec::new()));
  }
}

struct StubRegistry(PersistencePluginId, StubPlugins);

impl PersistencePluginRegistry for StubRegistry {
  fn journal(&self, id: &PersistencePluginId) -> Option<&dyn JournalPort> {
    (id == &self.0).then_some(&self.1)
  }
  fn snapshot_store(&self, id: &PersistencePluginId) -> Option<&dyn SnapshotStorePort> {
    (id == &self.0).then_some(&self.1)
  }
  fn durable_state_store(&self, id: &PersistencePluginId) -> Option<&dyn DurableStateStorePort> {
    (id == &self.0).then_some(&self.1)
  }
  fn read_journal(&self, id: &PersistencePluginId) -> Option<&dyn ReadJournalPort> {
    (id == &self.0).then_some(&self.1)
  }
  fn default_journal_id(&self) -> Option<&PersistencePluginId> {
    Some(&self.0)
  }
}

fn capture<T: Send + 'static>() -> (Arc<Mutex<Option<T>>>, PortCompletion<T>) {
  let slot = Arc::new(Mutex::new(None));
  let cb = Arc::clone(&slot);
  (slot, PortCompletion::new(move |value| *cb.lock().expect("lock") = Some(value)))
}

fn assert_send_sync_static<T: Send + Sync + 'static + ?Sized>() {}
#[test]
fn plugin_id_trims_preserves_case_and_validates() {
  let a = PersistencePluginId::new("  store.A  ").expect("valid");
  assert_eq!(a, PersistencePluginId::new("store.A").expect("valid"));
  assert_ne!(a, PersistencePluginId::new("store.a").expect("valid"));
  assert_eq!((a.as_str(), a.as_ref(), a.to_string().as_str()), ("store.A", "store.A", "store.A"));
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
  let reg: Box<dyn PersistencePluginRegistry> = Box::new(StubRegistry(id.clone(), StubPlugins));
  assert_eq!(reg.default_journal_id(), Some(&id));

  let (w_slot, w_cb) = capture();
  assert_eq!(format!("{w_cb:?}"), "PortCompletion(..)");
  let batch = JournalWriteBatch::new(String::from("p-1"), Vec::new()).expect("valid empty batch");
  assert!(batch.is_empty() && batch.persistence_id() == "p-1" && batch.lowest_sequence_nr().is_none());
  reg.journal(&id).expect("journal").write_messages(vec![batch], w_cb);
  assert!(w_slot.lock().expect("lock").take().expect("done").expect("ok")[0].as_ref().expect_err("rej").is_rejected());
  let replayed = Arc::new(Mutex::new(Vec::new()));
  let replayed_cb = Arc::clone(&replayed);
  let (r_slot, r_cb) = capture();
  reg.journal(&id).expect("journal").replay_messages(
    "p-1",
    1,
    10,
    10,
    Box::new(move |r| replayed_cb.lock().expect("lock").push(r.sequence_nr)),
    r_cb,
  );
  assert_eq!(*replayed.lock().expect("lock"), vec![1]);
  assert!(r_slot.lock().expect("lock").take().expect("done").is_err());

  let (s_slot, s_cb) = capture();
  reg.snapshot_store(&id).expect("snap").load_snapshot("p-1", SnapshotSelection::latest(), s_cb);
  let (g_slot, g_cb) = capture();
  reg.durable_state_store(&id).expect("durable").get_object("p-1", g_cb);
  let (q_slot, q_cb) = capture();
  reg.read_journal(&id).expect("read").durable_state_changes("orders", &ReadJournalOffset::NoOffset, 10, q_cb);
  assert!(s_slot.lock().expect("lock").take().expect("done").expect("ok").is_none());
  assert_eq!(g_slot.lock().expect("lock").take().expect("done").expect("ok"), (None, 2));
  assert!(q_slot.lock().expect("lock").take().expect("done").expect("ok").is_empty());
}

#[test]
fn selection_and_errors_match_specifications() {
  assert!(SnapshotSelection::latest().matches(0, 0) && !SnapshotSelection::none().matches(0, 0));
  assert!(JournalError::InvalidSequence { expected_min: 2, actual: 1 }.to_string().contains("expected >= 2"));
  assert!(SnapshotError::Rejected("quota".into()).is_rejected());
  assert!(DurableStateError::RevisionConflict { expected: 3, actual: 2 }.is_revision_conflict());
  assert!(ReadJournalError::UnsupportedQuery("tag".into()).to_string().contains("tag"));
  assert_eq!(ReadJournalOffset::default(), ReadJournalOffset::NoOffset);

  let unsorted = JournalWriteBatch::new(
    String::from("p-1"),
    vec![sample_record("p-1", 5), sample_record("p-1", 2), sample_record("p-1", 4)],
  )
  .expect("ok");
  assert_eq!((unsorted.lowest_sequence_nr(), unsorted.highest_sequence_nr()), (Some(2), Some(5)));
  assert!(JournalWriteBatch::new(String::from("p-1"), vec![sample_record("p-2", 1)])
    .expect_err("mismatch")
    .is_rejected());
}
