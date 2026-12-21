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

use std::{
  future::{ready, Future, Ready},
  pin::pin,
  task::{Context, Poll, Waker},
};

use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  journal::{
    JournalError, JournalPort, JournalRecord, JournalWriteBatch, ReplayFailure, ReplayRead, ReplayResult, WriteResult,
  },
  read_journal::{ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort},
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId, PersistencePluginRegistry,
};

struct StubPlugins;

fn sample_record(id: &str, sequence_nr: u64) -> JournalRecord {
  JournalRecord {
    persistence_id: id.to_owned(),
    sequence_nr,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: String::new(),
    adapter_manifest: String::new(),
    writer_uuid: String::new(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

impl JournalPort for StubPlugins {
  type WriteFuture<'a> = Ready<WriteResult>;
  type ReplayFuture<'a> = Ready<ReplayResult>;
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;

  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    ready(Ok(
      batches
        .into_iter()
        .map(|b| if b.is_empty() { Err(JournalError::Rejected("empty".into())) } else { Ok(()) })
        .collect(),
    ))
  }

  fn replay_messages<'a>(&'a self, read: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    if read.max == 0 || read.from_sequence_nr > read.to_sequence_nr {
      return ready(Ok(Vec::new()));
    }
    let prefix = (read.raw_offset == 0).then(|| sample_record(read.persistence_id, read.from_sequence_nr));
    ready(Err(ReplayFailure {
      prefix: prefix.into_iter().collect(),
      cause: JournalError::IoFailure("read error".into()),
    }))
  }

  fn delete_messages_to<'a>(&'a mut self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    ready(Ok(1))
  }
}

impl SnapshotStorePort for StubPlugins {
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(Ok(None))
  }
  fn save_snapshot(&mut self, _: SnapshotRecord) -> Self::SaveFuture<'_> {
    ready(Ok(()))
  }
  fn delete_snapshot<'a>(&'a mut self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }
  fn delete_snapshots<'a>(&'a mut self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

impl DurableStateStorePort for StubPlugins {
  type GetFuture<'a> = Ready<Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = Ready<Result<(), DurableStateError>>;
  type DeleteFuture<'a> = Ready<Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, _: &'a str) -> Self::GetFuture<'a> {
    ready(Ok((None, 2)))
  }
  fn upsert_object(&mut self, _: DurableStateRecord) -> Self::UpsertFuture<'_> {
    ready(Ok(()))
  }
  fn delete_object<'a>(&'a mut self, _: &'a str, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }
}

impl DurableStateStorePort for Offline {
  type GetFuture<'a> = Ready<Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = Ready<Result<(), DurableStateError>>;
  type DeleteFuture<'a> = Ready<Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, _: &'a str) -> Self::GetFuture<'a> {
    ready(Err(DurableStateError::Unavailable("offline".into())))
  }
  fn upsert_object(&mut self, _: DurableStateRecord) -> Self::UpsertFuture<'_> {
    ready(Err(DurableStateError::Unavailable("offline".into())))
  }
  fn delete_object<'a>(&'a mut self, _: &'a str, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Err(DurableStateError::Unavailable("offline".into())))
  }
}

impl ReadJournalPort for StubPlugins {
  type EventsByIdFuture<'a> = Ready<Result<Vec<ReadJournalEnvelope>, ReadJournalError>>;
  type EventsByTagFuture<'a> = Ready<Result<Vec<ReadJournalEnvelope>, ReadJournalError>>;
  type IdsFuture<'a> = Ready<Result<Vec<String>, ReadJournalError>>;
  type ChangesFuture<'a> = Ready<Result<Vec<ReadJournalChange>, ReadJournalError>>;

  fn events_by_persistence_id<'a>(&'a self, _: &'a str, _: u64, _: u64, _: usize) -> Self::EventsByIdFuture<'a> {
    ready(Ok(Vec::new()))
  }
  fn events_by_tag<'a>(&'a self, _: &'a str, _: &'a ReadJournalOffset, _: usize) -> Self::EventsByTagFuture<'a> {
    ready(Ok(Vec::new()))
  }
  fn persistence_ids<'a>(&'a self, _: Option<&'a str>, _: usize) -> Self::IdsFuture<'a> {
    ready(Ok(Vec::new()))
  }
  fn durable_state_changes<'a>(&'a self, _: &'a str, _: &'a ReadJournalOffset, _: usize) -> Self::ChangesFuture<'a> {
    ready(Ok(Vec::new()))
  }
}

struct Offline;

impl JournalPort for Offline {
  type WriteFuture<'a> = Ready<WriteResult>;
  type ReplayFuture<'a> = Ready<ReplayResult>;
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;

  fn write_messages(&mut self, _: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    ready(Err(JournalError::Unavailable("offline".into())))
  }

  fn replay_messages<'a>(&'a self, _: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    ready(Err(ReplayFailure { prefix: vec![], cause: JournalError::Unavailable("offline".into()) }))
  }

  fn delete_messages_to<'a>(&'a mut self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    ready(Err(JournalError::Unavailable("offline".into())))
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    ready(Err(JournalError::Unavailable("offline".into())))
  }
}

impl SnapshotStorePort for Offline {
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(Err(SnapshotError::Unavailable("offline".into())))
  }
  fn save_snapshot(&mut self, _: SnapshotRecord) -> Self::SaveFuture<'_> {
    ready(Err(SnapshotError::Unavailable("offline".into())))
  }
  fn delete_snapshot<'a>(&'a mut self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Err(SnapshotError::Unavailable("offline".into())))
  }
  fn delete_snapshots<'a>(&'a mut self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Err(SnapshotError::Unavailable("offline".into())))
  }
}

struct MinimalRegistry;

impl PersistencePluginRegistry for MinimalRegistry {
  fn journal(&mut self, _: &PersistencePluginId) -> Option<&mut dyn ErasedJournal> {
    None
  }

  fn snapshot_store(&mut self, _: &PersistencePluginId) -> Option<&mut dyn ErasedSnapshotStore> {
    None
  }

  fn durable_state_store(&mut self, _: &PersistencePluginId) -> Option<&mut dyn ErasedDurableStateStore> {
    None
  }

  fn read_journal(&self, _: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    None
  }
}

struct StubRegistry(PersistencePluginId, StubPlugins, Offline);

impl PersistencePluginRegistry for StubRegistry {
  fn journal(&mut self, id: &PersistencePluginId) -> Option<&mut dyn ErasedJournal> {
    if id.as_str() == "offline" {
      return Some(&mut self.2);
    }
    (id == &self.0).then_some(&mut self.1)
  }
  fn snapshot_store(&mut self, id: &PersistencePluginId) -> Option<&mut dyn ErasedSnapshotStore> {
    if id.as_str() == "offline" {
      return Some(&mut self.2);
    }
    (id == &self.0).then_some(&mut self.1)
  }
  fn default_snapshot_store_id(&self) -> Option<&PersistencePluginId> {
    Some(&self.0)
  }
  fn durable_state_store(&mut self, id: &PersistencePluginId) -> Option<&mut dyn ErasedDurableStateStore> {
    if id.as_str() == "offline" {
      return Some(&mut self.2);
    }
    (id == &self.0).then_some(&mut self.1)
  }
  fn default_durable_state_store_id(&self) -> Option<&PersistencePluginId> {
    Some(&self.0)
  }
  fn read_journal(&self, id: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    (id == &self.0).then_some(&self.1)
  }
  fn default_journal_id(&self) -> Option<&PersistencePluginId> {
    Some(&self.0)
  }
}

fn immediate<F: Future>(op: F) -> F::Output {
  match pin!(op).poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(value) => value,
    | Poll::Pending => panic!("stub returned Pending"),
  }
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
fn registry_selects_journals_and_preserves_partial_failures() {
  assert_send_sync_static::<dyn ErasedJournal>();
  assert_send_sync_static::<dyn ErasedReadJournal>();
  assert_send_sync_static::<dyn PersistencePluginRegistry>();

  let id = PersistencePluginId::new("fraktor.persistence.inmem").expect("valid");
  let mut reg: Box<dyn PersistencePluginRegistry> = Box::new(StubRegistry(id.clone(), StubPlugins, Offline));
  assert_eq!(reg.default_journal_id(), Some(&id));

  assert!(reg.journal(&PersistencePluginId::new("missing").unwrap()).is_none());
  let offline = reg.journal(&PersistencePluginId::new("offline").unwrap()).unwrap();
  let key = String::from("p-1");
  assert_eq!(
    immediate(offline.read_highest_sequence_nr_erased(&key, 99)),
    Err(JournalError::Unavailable("offline".into()))
  );
  assert_eq!(immediate(offline.delete_messages_to_erased(&key, 1)), Err(JournalError::Unavailable("offline".into())));
  let journal = reg.journal(&id).unwrap();
  assert_eq!(immediate(journal.read_highest_sequence_nr_erased(&key, 99)), Ok(1));
  assert_eq!(immediate(journal.delete_messages_to_erased(&key, 1)), Ok(()));
  let batch = JournalWriteBatch::new(String::from("p-1"), Vec::new()).expect("valid empty batch");
  assert!(batch.is_empty() && batch.persistence_id() == "p-1" && batch.lowest_sequence_nr().is_none());
  let result = immediate(journal.write_messages_erased(vec![batch])).unwrap();
  assert!(result[0].as_ref().unwrap_err().is_rejected());
  let read = ReplayRead {
    persistence_id: "p-1",
    session_id: 3,
    batch_id: 4,
    from_sequence_nr: 1,
    to_sequence_nr: 10,
    raw_offset: 0,
    max: 10,
  };
  let failure = immediate(journal.replay_messages_erased(read)).unwrap_err();
  assert_eq!(failure.prefix, [sample_record("p-1", 1)]);
  assert_eq!(failure.cause, JournalError::IoFailure("read error".into()));
  let inverted = ReplayRead { from_sequence_nr: 11, ..read };
  assert_eq!(immediate(journal.replay_messages_erased(inverted)), Ok(vec![]));
}

#[test]
fn registry_returns_a_store_that_allows_shared_loads() {
  assert_send_sync_static::<dyn ErasedSnapshotStore>();
  let id = PersistencePluginId::new("snapshots").unwrap();
  let mut reg = StubRegistry(id.clone(), StubPlugins, Offline);
  assert_eq!(reg.default_snapshot_store_id(), Some(&id));
  assert!(reg.snapshot_store(&PersistencePluginId::new("missing").unwrap()).is_none());
  let key = String::from("p-1");
  let offline = reg.snapshot_store(&PersistencePluginId::new("offline").unwrap()).unwrap();
  let failure = SnapshotError::Unavailable("offline".into());
  assert_eq!(immediate(offline.load_snapshot_erased(&key, SnapshotSelection::latest())), Err(failure.clone()));
  let row = SnapshotRecord {
    persistence_id: key.clone(),
    sequence_nr: 1,
    timestamp_millis: 2,
    payload: vec![3],
    serializer_id: 4,
    manifest: String::new(),
  };
  assert_eq!(immediate(offline.save_snapshot_erased(row)), Err(failure.clone()));
  assert_eq!(immediate(offline.delete_snapshot_erased(&key, 1, Some(2))), Err(failure.clone()));
  assert_eq!(immediate(offline.delete_snapshots_erased(&key, SnapshotSelection::latest())), Err(failure));
  let store: &dyn ErasedSnapshotStore = reg.snapshot_store(&id).unwrap();
  let first = store.load_snapshot_erased(&key, SnapshotSelection::latest());
  let second = store.load_snapshot_erased(&key, SnapshotSelection::none());
  assert_eq!(immediate(second), Ok(None));
  assert_eq!(immediate(first), Ok(None));
}

#[test]
fn durable_lookup_preserves_tombstones_and_store_failures() {
  assert_send_sync_static::<dyn ErasedDurableStateStore>();
  let id = PersistencePluginId::new("state").unwrap();
  let mut reg = StubRegistry(id.clone(), StubPlugins, Offline);
  assert_eq!(reg.default_durable_state_store_id(), Some(&id));
  assert!(reg.durable_state_store(&PersistencePluginId::new("missing").unwrap()).is_none());
  let key = String::from("p-1");
  let offline = reg.durable_state_store(&PersistencePluginId::new("offline").unwrap()).unwrap();
  let failure = DurableStateError::Unavailable("offline".into());
  assert_eq!(immediate(offline.get_object_erased(&key)), Err(failure.clone()));
  let row = DurableStateRecord {
    persistence_id: key.clone(),
    revision: 1,
    payload: vec![7],
    serializer_id: 4,
    manifest: String::new(),
    tag: "orders".into(),
    timestamp_millis: 2,
  };
  assert_eq!(immediate(offline.upsert_object_erased(row)), Err(failure.clone()));
  assert_eq!(immediate(offline.delete_object_erased(&key, Some(2))), Err(failure));
  let store: &dyn ErasedDurableStateStore = reg.durable_state_store(&id).unwrap();
  let first = store.get_object_erased(&key);
  let second = store.get_object_erased(&key);
  assert_eq!(immediate(second), Ok((None, 2)));
  assert_eq!(immediate(first), Ok((None, 2)));
}

#[test]
fn read_journal_allows_overlapping_queries_through_shared_lookups() {
  let id = PersistencePluginId::new("fraktor.persistence.inmem").unwrap();
  let reg: Box<dyn PersistencePluginRegistry> = Box::new(StubRegistry(id.clone(), StubPlugins, Offline));
  assert!(reg.read_journal(&PersistencePluginId::new("missing").unwrap()).is_none());
  let journal = reg.read_journal(&id).unwrap();
  let offset = ReadJournalOffset::Sequence(5);
  let key = String::from("orders");
  let first = journal.events_by_persistence_id_erased(&key, 1, 9, 10);
  let tags = journal.events_by_tag_erased(&key, &offset, 2);
  let ids = journal.persistence_ids_erased(Some(&key), 1);
  let changes = reg.read_journal(&id).unwrap().durable_state_changes_erased(&key, &offset, 10);
  assert_eq!(immediate(changes), Ok(vec![]));
  assert_eq!(immediate(ids), Ok(vec![]));
  assert_eq!(immediate(tags), Ok(vec![]));
  assert_eq!(immediate(first), Ok(vec![]));
}

#[test]
fn selection_and_errors_match_specifications() {
  assert!(SnapshotSelection::latest().matches(0, 0) && !SnapshotSelection::none().matches(0, 0));
  assert!(JournalError::InvalidSequence { expected_min: 2, actual: 1 }.to_string().contains("expected >= 2"));
  assert!(SnapshotError::Rejected("quota".into()).is_rejected());
  assert!(DurableStateError::RevisionConflict { expected: 3, actual: 2 }.is_revision_conflict());
  assert!(ReadJournalError::UnsupportedQuery("tag".into()).to_string().contains("tag"));
  assert_eq!(ReadJournalOffset::default(), ReadJournalOffset::NoOffset);
  assert_eq!(format!("{:?}", ReadJournalOffset::TimeBasedUuid("raw-uuid".into())), "TimeBasedUuid(..)");
  assert_eq!(format!("{:?}", ReadJournalOffset::Opaque("raw-tok".into())), "Opaque(..)");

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

#[test]
fn minimal_registry_defaults_return_none_without_overrides() {
  let id = PersistencePluginId::new("fraktor.persistence.inmem").expect("valid");
  let mut reg: Box<dyn PersistencePluginRegistry> = Box::new(MinimalRegistry);
  assert_eq!(reg.default_journal_id(), None);
  assert_eq!(reg.default_snapshot_store_id(), None);
  assert_eq!(reg.default_durable_state_store_id(), None);
  assert_eq!(reg.default_read_journal_id(), None);
  assert!(reg.journal(&id).is_none());
  assert!(reg.snapshot_store(&id).is_none());
  assert!(reg.durable_state_store(&id).is_none());
  assert!(reg.read_journal(&id).is_none());
}

#[test]
fn write_batch_preserves_length_order_and_content_across_ownership_transfer() {
  let empty = JournalWriteBatch::new(String::from("p-empty"), Vec::new()).expect("empty batch");
  assert_eq!(empty.persistence_id(), "p-empty");
  assert_eq!(empty.len(), 0);
  assert!(empty.is_empty());
  assert!(empty.records().is_empty());
  assert_eq!((empty.lowest_sequence_nr(), empty.highest_sequence_nr()), (None, None));
  assert!(empty.into_records().is_empty());

  let expected = vec![
    JournalRecord {
      persistence_id: String::from("p-multi"),
      sequence_nr: 5,
      payload: vec![1, 2],
      serializer_id: 10,
      manifest: String::from("evt.a"),
      adapter_manifest: String::from("adapter.a"),
      writer_uuid: String::from("w-1"),
      timestamp_millis: 100,
      tags: vec![String::from("t1")],
      deleted: false,
    },
    JournalRecord {
      persistence_id: String::from("p-multi"),
      sequence_nr: 2,
      payload: vec![3, 4, 5],
      serializer_id: 20,
      manifest: String::from("evt.b"),
      adapter_manifest: String::from("adapter.b"),
      writer_uuid: String::from("w-2"),
      timestamp_millis: 200,
      tags: vec![String::from("t2"), String::from("t3")],
      deleted: true,
    },
    JournalRecord {
      persistence_id: String::from("p-multi"),
      sequence_nr: 9,
      payload: Vec::new(),
      serializer_id: 30,
      manifest: String::new(),
      adapter_manifest: String::new(),
      writer_uuid: String::from("w-1"),
      timestamp_millis: 300,
      tags: Vec::new(),
      deleted: false,
    },
  ];
  let batch = JournalWriteBatch::new(String::from("p-multi"), expected.clone()).expect("multi-record batch");
  assert_eq!(batch.persistence_id(), "p-multi");
  assert_eq!(batch.len(), expected.len());
  assert!(!batch.is_empty());
  assert_eq!((batch.lowest_sequence_nr(), batch.highest_sequence_nr()), (Some(2), Some(9)));
  let borrowed = batch.records().to_vec();
  assert_eq!(borrowed, expected);
  let consumed = batch.into_records();
  assert_eq!(consumed.len(), borrowed.len());
  assert_eq!(consumed, borrowed);
  assert_eq!(consumed, expected);
}

#[test]
fn error_displays_and_offset_debug_cover_all_variants() {
  assert!(JournalError::Rejected("dup".into()).to_string().contains("dup"));
  assert!(JournalError::IoFailure("disk".into()).to_string().contains("disk"));
  assert!(JournalError::Serialization("bad".into()).to_string().contains("bad"));
  assert!(JournalError::Unavailable("down".into()).to_string().contains("down"));
  assert!(!JournalError::Unavailable("down".into()).is_rejected());

  assert!(SnapshotError::Rejected("quota".into()).to_string().contains("quota"));
  assert!(SnapshotError::IoFailure("disk".into()).to_string().contains("disk"));
  assert!(SnapshotError::Serialization("bad".into()).to_string().contains("bad"));
  assert!(SnapshotError::Unavailable("down".into()).to_string().contains("down"));
  assert!(!SnapshotError::Unavailable("down".into()).is_rejected());

  assert!(DurableStateError::RevisionConflict { expected: 3, actual: 2 }.to_string().contains("expected 3, actual 2"));
  assert!(DurableStateError::Rejected("denied".into()).to_string().contains("denied"));
  assert!(DurableStateError::IoFailure("disk".into()).to_string().contains("disk"));
  assert!(DurableStateError::Serialization("bad".into()).to_string().contains("bad"));
  assert!(DurableStateError::Unavailable("down".into()).to_string().contains("down"));
  assert!(!DurableStateError::Unavailable("down".into()).is_revision_conflict());

  assert!(ReadJournalError::InvalidOffset("neg".into()).to_string().contains("neg"));
  assert!(ReadJournalError::IoFailure("disk".into()).to_string().contains("disk"));
  assert!(ReadJournalError::Unavailable("down".into()).to_string().contains("down"));

  assert_eq!(format!("{:?}", ReadJournalOffset::NoOffset), "NoOffset");
  assert_eq!(format!("{:?}", ReadJournalOffset::Sequence(42)), "Sequence(42)");
}
