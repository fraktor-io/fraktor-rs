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

//! Port of Pekko v2.0.0
//! `persistence/src/test/scala/org/apache/pekko/persistence/EndToEndEventAdapterSpec.scala`.
//!
//! All three cases are ported here. The file journal stands for LevelDB: it also keeps the events
//! from one actor system to the next.

use std::{
  env, fs,
  num::NonZeroUsize,
  path::{Path, PathBuf},
  process,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
};

use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_persistence::PersistenceBundle;
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapterSettings, ReadEventAdapter, WriteEventAdapter},
  extension::{Persistence, PersistenceSetup, PluginLookupError},
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::persisting_actor::{persister, stop, GetState};

const JOURNAL: &str = "pekko.persistence.journal.leveldb";
const SNAPSHOT_STORE: &str = "pekko.persistence.snapshot-store.local";

const TYPE_A: &str = "org.apache.pekko.persistence.EndToEndEventAdapterSpec$A";
const TYPE_B: &str = "org.apache.pekko.persistence.EndToEndEventAdapterSpec$B";
const TYPE_JSON: &str = "org.apache.pekko.persistence.EndToEndEventAdapterSpec$JSON";

static NEXT_DIR_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug, PartialEq)]
struct A(String);

#[derive(Clone, Debug, PartialEq)]
struct B(String);

#[derive(Clone, Debug, PartialEq)]
struct NewA(String);

#[derive(Clone, Debug, PartialEq)]
struct NewB(String);

/// The only type that has a serializer, so an event that no adapter wrote cannot be stored.
struct Json(String);

/// Stands for the four adapters of the original, which differ in the payloads that they read and in
/// the event that they make of one.
struct EndToEndAdapter {
  prefix: char,
  read: fn(String) -> Message,
}

impl EndToEndAdapter {
  fn named(prefix: char, read: fn(String) -> Message) -> EventAdapter {
    EventAdapter::new(Self { prefix, read })
  }
}

fn app_model(event: &Message) -> Result<(&'static str, &String), ActorError> {
  let a = event.downcast_ref::<A>().map(|A(payload)| (TYPE_A, payload));
  let b = event.downcast_ref::<B>().map(|B(payload)| (TYPE_B, payload));
  a.or(b).ok_or_else(|| ActorError::message("not an event of the application"))
}

impl WriteEventAdapter for EndToEndAdapter {
  fn manifest(&self, event: &Message) -> Result<String, ActorError> {
    app_model(event).map(|(type_name, _)| type_name.into())
  }

  fn to_journal(&self, event: &Message) -> Result<Message, ActorError> {
    app_model(event).map(|(_, payload)| Message::new(Json(payload.clone())))
  }
}

impl ReadEventAdapter for EndToEndAdapter {
  fn from_journal(&self, event: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    let payload = event.downcast_ref::<Json>().map(|Json(payload)| payload);
    let own = payload.filter(|payload| payload.starts_with(self.prefix));
    Ok(own.map(|payload| (self.read)(payload.clone())).into_iter().collect())
  }
}

struct JsonSerializer;

impl Serializer for JsonSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9_602)
  }

  fn class_name(&self) -> &str {
    "example.JsonSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let Json(payload) = message.downcast_ref().ok_or_else(not_serializable)?;
    Ok(payload.clone().into_bytes())
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    String::from_utf8(bytes.to_vec()).map(|payload| Message::new(Json(payload))).map_err(|_| not_serializable())
  }
}

fn not_serializable() -> SerializationError {
  SerializationError::new(SerializationErrorKind::NotSerializable, "not a JSON of this specification")
}

struct TempDir(PathBuf);

impl TempDir {
  fn new() -> Self {
    let id = NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-end-to-end-event-adapter-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

/// The bindings that `adaptersConfig` and `newAdaptersConfig` share (`EndToEndEventAdapterSpec.scala:150-157,170-177`).
fn bindings() -> EventAdapterSettings {
  EventAdapterSettings::new()
    .with_binding(TYPE_A, ["a"])
    .with_binding(TYPE_B, ["b"])
    .with_binding(TYPE_JSON, ["a", "b"])
}

fn adapters_config() -> EventAdapterSettings {
  bindings()
    .with_adapter("a", |_| Ok(EndToEndAdapter::named('a', |payload| Message::new(A(payload)))))
    .with_adapter("b", |_| Ok(EndToEndAdapter::named('b', |payload| Message::new(B(payload)))))
}

fn new_adapters_config() -> EventAdapterSettings {
  bindings()
    .with_adapter("a", |_| Ok(EndToEndAdapter::named('a', |payload| Message::new(NewA(payload)))))
    .with_adapter("b", |_| Ok(EndToEndAdapter::named('b', |payload| Message::new(NewB(payload)))))
}

/// `adaptersConfig` without the adapter `a` and the binding of `A` (`EndToEndEventAdapterSpec.scala:256-259`).
fn missing_adapter_config() -> EventAdapterSettings {
  EventAdapterSettings::new()
    .with_adapter("b", |_| Ok(EndToEndAdapter::named('b', |payload| Message::new(B(payload)))))
    .with_binding(TYPE_B, ["b"])
    .with_binding(TYPE_JSON, ["a", "b"])
}

/// Runs `block` in a system over the files below `root`, and returns after the system has ended.
fn with_actor_system(
  name: &str,
  root: &Path,
  event_adapters: EventAdapterSettings,
  block: impl FnOnce(&mut FraktorSpec),
) {
  let journal = PersistenceBundle::file_journal_plugin(root.join("journal")).with_event_adapters(event_adapters);
  let persistence = PersistenceSetup::new()
    .with_plugin(JOURNAL, journal)
    .with_default_journal(JOURNAL)
    .with_plugin(SNAPSHOT_STORE, PersistenceBundle::local_snapshot_store_plugin(root.join("snapshots")))
    .with_default_snapshot_store(SNAPSHOT_STORE);
  let serialization = SerializationSetup::new(|cx| {
    let types = cx.types();
    types.register::<A>(TYPE_A);
    types.register::<B>(TYPE_B);
    let json = types.register::<Json>(TYPE_JSON);
    vec![SerializerDetails::new("json", Arc::new(JsonSerializer), vec![json])]
  });
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
    .with_setup(persistence)
    .with_setup(serialization);
  let mut spec = FraktorSpec::with_setup(name, setup);
  block(&mut spec);
  spec.terminate();
}

/// Persists `A("a1")` and `B("b1")`, stops the actor, and has a second one recover both.
fn write_and_recover(spec: &mut FraktorSpec, persistence_id: &'static str) {
  let mut probe = TestProbe::new(spec.system_mut());
  let first = persister(spec, persistence_id, JOURNAL);
  probe.send(&first, A("a1".into()));
  probe.send(&first, B("b1".into()));
  assert_eq!(probe.expect_msg_type::<A>(), A("a1".into()));
  assert_eq!(probe.expect_msg_type::<B>(), B("b1".into()));
  stop(&mut probe, &first);

  let second = persister(spec, persistence_id, JOURNAL);
  probe.send(&second, GetState);
  assert_eq!(probe.expect_msg_type::<A>(), A("a1".into()));
  assert_eq!(probe.expect_msg_type::<B>(), B("b1".into()));
}

// EventAdapters in end-to-end scenarios must: use the same adapter when reading as was used when
// writing to the journal
#[test]
fn use_the_same_adapter_when_reading_as_was_used_when_writing_to_the_journal() {
  let root = TempDir::new();
  with_actor_system("SimpleSystem", &root.0, adapters_config(), |spec| write_and_recover(spec, "p1"));
}

// EventAdapters in end-to-end scenarios must: allow using an adapter, when write was performed
// without an adapter
//
// Despite its name, the original writes with `adaptersConfig` here (`EndToEndEventAdapterSpec.scala:219`).
#[test]
fn allow_using_an_adapter_when_write_was_performed_without_an_adapter() {
  let root = TempDir::new();
  with_actor_system("NoAdapterSystem", &root.0, adapters_config(), |spec| write_and_recover(spec, "p2"));
  with_actor_system("NowAdaptersAddedSystem", &root.0, new_adapters_config(), |spec| {
    let mut probe = TestProbe::new(spec.system_mut());
    let actor = persister(spec, "p2", JOURNAL);
    probe.send(&actor, GetState);
    assert_eq!(probe.expect_msg_type::<NewA>(), NewA("a1".into()));
    assert_eq!(probe.expect_msg_type::<NewB>(), NewB("b1".into()));
  });
}

// EventAdapters in end-to-end scenarios must: give nice error message when unable to play back as
// adapter does not exist
//
// The typed error of a failed `require` stands for the `IllegalArgumentException` of the original.
#[test]
fn give_nice_error_message_when_unable_to_play_back_as_adapter_does_not_exist() {
  let root = TempDir::new();
  with_actor_system("MissingAdapterSystem", &root.0, missing_adapter_config(), |spec| {
    let persistence = Persistence::get(&spec.system().downgrade()).expect("the extension");
    let error = persistence.adapters_for(JOURNAL).expect_err("the adapter is missing");
    let PluginLookupError::Extension(error) = error else { panic!("the journal is configured: {error}") };
    assert_eq!(error.cause_name(), "EventAdaptersError");
    let expected = "was bound to undefined event-adapter: a (bindings: [a, b], known adapters: b)";
    assert!(error.message().contains(expected), "{error}");
  });
}
