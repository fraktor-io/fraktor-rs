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

//! The serializer manifest that events and snapshots are stored with, for each kind of serializer (#3346).
//!
//! `Serializer.scala:98-101`, `MessageSerializer.scala:196-197,237-242`, `SnapshotSerializer.scala:84`,
//! and the serializer of `SnapshotSerializationSpec.scala:39-60`, which asks for the class.

use std::{
  borrow::Cow,
  future::{ready, Ready},
  mem,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, SerializationExtension,
    Serializer, SerializerId, SerializerWithStringManifest,
  },
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{Persistence, PersistenceSetup, PluginSettings},
  snapshot::{
    protocol::{LoadSnapshot, LoadSnapshotResult, SaveSnapshot, SaveSnapshotSuccess, SnapshotMetadata},
    SnapshotStore,
  },
};
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

const SNAPSHOT_STORE: &str = "test.snapshot-store";
const TYPE_NAME: &str = "example.Stored";
const STRING_MANIFEST: &str = "stored.v1";

#[derive(Debug, PartialEq)]
struct Stored(u8);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Wants {
  Nothing,
  TypeName,
  OwnString,
}

/// Refuses bytes that come without the manifest it asked for, and notes each manifest it reads.
#[derive(Clone)]
struct Noting {
  wants: Wants,
  read: Arc<Mutex<Vec<Option<String>>>>,
}

impl Noting {
  fn decode(
    &self,
    bytes: &[u8],
    manifest: Option<&str>,
    expected: Option<&str>,
  ) -> Result<Message, SerializationError> {
    self.read.lock().unwrap().push(manifest.map(str::to_owned));
    match bytes {
      | [value] if manifest == expected => Ok(Message::new(Stored(*value))),
      | _ => Err(refused(format!("{:?} got the manifest {manifest:?}", self.wants))),
    }
  }
}

fn refused(reason: impl Into<String>) -> SerializationError {
  SerializationError::new(SerializationErrorKind::NotSerializable, reason.into())
}

impl Serializer for Noting {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(5_177)
  }

  fn class_name(&self) -> &str {
    "example.Noting"
  }

  fn include_manifest(&self) -> bool {
    self.wants != Wants::Nothing
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    message.downcast_ref::<Stored>().map(|stored| vec![stored.0]).ok_or_else(|| refused("not a stored value"))
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let expected = (self.wants == Wants::TypeName).then_some(TYPE_NAME);
    self.decode(bytes, manifest.map(SerializableType::name), expected)
  }

  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    (self.wants == Wants::OwnString).then_some(self as &dyn SerializerWithStringManifest)
  }
}

impl SerializerWithStringManifest for Noting {
  fn manifest(&self, _: &Message) -> Cow<'static, str> {
    Cow::Borrowed(STRING_MANIFEST)
  }

  fn deserialize_binary_with_manifest(
    &self,
    bytes: &[u8],
    manifest: &str,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    self.decode(bytes, Some(manifest), Some(STRING_MANIFEST))
  }
}

/// Keeps the snapshot that was saved last.
#[derive(Clone, Default)]
struct LastSnapshot(Arc<Mutex<Option<SnapshotRecord>>>);

impl SnapshotStorePort for LastSnapshot {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(Ok(self.0.lock().unwrap().clone()))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    *self.0.lock().unwrap() = Some(snapshot);
    ready(Ok(()))
  }

  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

struct Fixture {
  spec: FraktorSpec,
  read: Arc<Mutex<Vec<Option<String>>>>,
  snapshots: LastSnapshot,
}

impl Fixture {
  fn new(wants: Wants) -> Self {
    let read = Arc::default();
    let serializer = Noting { wants, read: Arc::clone(&read) };
    let serialization = SerializationSetup::new(move |cx| {
      let stored = cx.types().register::<Stored>(TYPE_NAME);
      vec![SerializerDetails::new("noting", Arc::new(serializer.clone()), vec![stored])]
    });
    let snapshots = LastSnapshot::default();
    let backend = snapshots.clone();
    let plugin = PluginSettings::new(move |_, _| {
      let backend = backend.clone();
      Ok(SnapshotStore::props(move || backend.clone()))
    });
    let persistence =
      PersistenceSetup::new().with_plugin(SNAPSHOT_STORE, plugin).with_default_snapshot_store(SNAPSHOT_STORE);
    let setup = ActorSystemSetup::empty().with_setup(serialization).with_setup(persistence);
    Self { spec: FraktorSpec::with_setup("SerializerManifestSpec", setup), read, snapshots }
  }

  /// The manifests that the serializer was given since the last call.
  fn take_read(&self) -> Vec<Option<String>> {
    mem::take(&mut *self.read.lock().unwrap())
  }

  fn event_comes_back(&self, stored: &str, read: Option<&str>) {
    let serialization = self.spec.system().extension(&SerializationExtension).expect("serialization");
    let event = PersistentRepr {
      persistence_id: "p".into(),
      sequence_nr: 1,
      writer_uuid: "w".into(),
      timestamp_millis: 0,
      manifest: "adapter.v1".into(),
      tags: Vec::new(),
      deleted: false,
      payload: Message::new(Stored(7)),
      sender: None,
    };
    let record = event.to_journal_record(&serialization).expect("the event is encoded");
    assert_eq!((&*record.manifest, &*record.adapter_manifest), (stored, "adapter.v1"));

    let replayed = PersistentRepr::from_journal_record(&record, &serialization).expect("the event is replayed");
    assert_eq!(replayed.payload.downcast_ref::<Stored>(), Some(&Stored(7)));
    assert_eq!(self.take_read(), [read.map(str::to_owned)]);
  }

  fn snapshot_comes_back(&mut self, stored: &str, read: Option<&str>) {
    let persistence = Persistence::get(&self.spec.system().downgrade()).expect("persistence");
    let store = persistence.snapshot_store_for("").expect("snapshot store");
    let mut probe = TestProbe::new(self.spec.system_mut());
    let metadata = SnapshotMetadata { persistence_id: "p".into(), sequence_nr: 1, timestamp_millis: 0 };
    store.tell(SaveSnapshot { metadata, snapshot: Message::new(Stored(9)) }, probe.ref_handle());
    probe.expect_msg_type::<SaveSnapshotSuccess>();
    assert_eq!(self.snapshots.0.lock().unwrap().as_ref().expect("a saved snapshot").manifest, stored);

    let criteria = SnapshotSelection::latest();
    store.tell(LoadSnapshot { persistence_id: "p".into(), criteria, to_sequence_nr: 1 }, probe.ref_handle());
    let loaded = probe.expect_msg_type::<LoadSnapshotResult>().snapshot.expect("the snapshot is loaded");
    assert_eq!(loaded.snapshot.downcast_ref::<Stored>(), Some(&Stored(9)));
    assert_eq!(self.take_read(), [read.map(str::to_owned)]);
  }
}

#[test]
fn an_event_keeps_the_type_name_for_a_serializer_that_asks_for_it() {
  Fixture::new(Wants::TypeName).event_comes_back(TYPE_NAME, Some(TYPE_NAME));
}

#[test]
fn a_snapshot_keeps_the_type_name_for_a_serializer_that_asks_for_it() {
  Fixture::new(Wants::TypeName).snapshot_comes_back(TYPE_NAME, Some(TYPE_NAME));
}

#[test]
fn a_serializer_without_a_manifest_reads_none() {
  let mut fixture = Fixture::new(Wants::Nothing);
  fixture.event_comes_back("", None);
  fixture.snapshot_comes_back("", None);
}

#[test]
fn a_serializer_with_a_string_manifest_reads_its_own() {
  let mut fixture = Fixture::new(Wants::OwnString);
  fixture.event_comes_back(STRING_MANIFEST, Some(STRING_MANIFEST));
  fixture.snapshot_comes_back(STRING_MANIFEST, Some(STRING_MANIFEST));
}
