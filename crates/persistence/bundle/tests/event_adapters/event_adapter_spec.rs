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
//! `persistence/src/test/scala/org/apache/pekko/persistence/EventAdapterSpec.scala`.
//!
//! All five cases are ported here. The journals keep serialized events, so the serializer below
//! stands for the Java serialization that the original allows.

use std::{collections::BTreeSet, str::from_utf8, sync::Arc};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::WeakActorSystem,
    logging::{LogClass, LogLevel, LogPublisher},
    setup::ActorSystemSetup,
    supervision::ActorError,
  },
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapterSettings, ReadEventAdapter, WriteEventAdapter},
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
  snapshot::SnapshotStore,
};
use fraktor_persistence_testkit::memory::{InMemoryJournal, InMemorySnapshotStore};
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::persisting_actor::{persister, stop, GetState};

const INMEM: &str = "pekko.persistence.journal.inmem";
const WITH_ACTOR_SYSTEM: &str = "pekko.persistence.journal.with-actor-system";
const REPLAY_PASS_THROUGH: &str = "pekko.persistence.journal.replay-pass-through-adapter-journal";
const NO_ADAPTER: &str = "pekko.persistence.journal.no-adapter";
const SNAPSHOT_STORE: &str = "pekko.persistence.snapshot-store.local";

const JOURNAL_MODEL: &str = "org.apache.pekko.persistence.EventAdapterSpec$JournalModel";
const TAGGED: &str = "org.apache.pekko.persistence.EventAdapterSpec$Tagged";
const DOMAIN_EVENT: &str = "org.apache.pekko.persistence.EventAdapterSpec$DomainEvent";
const USER_DATA_CHANGED: &str = "org.apache.pekko.persistence.EventAdapterSpec$UserDataChanged";

#[derive(Clone, Debug, PartialEq)]
struct UserDataChanged {
  country_code: String,
  age: u8,
}

/// What the journal stores for an event. The tags are part of the stored payload.
#[derive(Clone, Debug, PartialEq)]
struct Tagged {
  payload: UserDataChanged,
  tags: BTreeSet<String>,
}

fn user(age: u8) -> UserDataChanged {
  UserDataChanged { country_code: "name".into(), age }
}

fn adult(payload: UserDataChanged) -> Tagged {
  Tagged { payload, tags: BTreeSet::from(["adult".into()]) }
}

/// Stands for `UserAgeTaggingAdapter` and its subclass `ReplayPassThroughAdapter`, which differ in
/// what they make of a stored event.
struct UserAgeTaggingAdapter {
  read: fn(Tagged) -> Message,
}

impl WriteEventAdapter for UserAgeTaggingAdapter {
  fn manifest(&self, _: &Message) -> Result<String, ActorError> {
    Ok(String::new())
  }

  fn to_journal(&self, event: &Message) -> Result<Message, ActorError> {
    let event = event.downcast_ref::<UserDataChanged>().ok_or_else(|| ActorError::message("not a domain event"))?;
    let tag = if event.age > 18 { "adult" } else { "minor" };
    Ok(Message::new(Tagged { payload: event.clone(), tags: BTreeSet::from([tag.into()]) }))
  }
}

impl ReadEventAdapter for UserAgeTaggingAdapter {
  fn from_journal(&self, event: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    let stored = event.downcast_ref::<Tagged>().ok_or_else(|| ActorError::message("not a journal model"))?;
    Ok(vec![(self.read)(stored.clone())])
  }
}

struct LoggingAdapter(LogPublisher);

impl LoggingAdapter {
  fn new(system: &WeakActorSystem) -> Self {
    let events = system.event_stream().expect("the system runs");
    Self(LogPublisher::new(&events, "EventAdapterSpec", LogClass::new(0)))
  }
}

impl WriteEventAdapter for LoggingAdapter {
  fn manifest(&self, _: &Message) -> Result<String, ActorError> {
    Ok(String::new())
  }

  fn to_journal(&self, event: &Message) -> Result<Message, ActorError> {
    self.0.log(LogLevel::Info, "On its way to the journal: {}", &[format!("{event:?}")]);
    Ok(event.clone())
  }
}

impl ReadEventAdapter for LoggingAdapter {
  fn from_journal(&self, event: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    self.0.log(LogLevel::Info, "On its way out from the journal: {}", &[format!("{event:?}")]);
    Ok(vec![event.clone()])
  }
}

/// Writes `country,age` for a [`UserDataChanged`] and `country,age,tag` for a [`Tagged`].
struct EventSerializer;

impl Serializer for EventSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9_601)
  }

  fn class_name(&self) -> &str {
    "example.EventSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let fields = |event: &UserDataChanged| format!("{},{}", event.country_code, event.age);
    let text = match (message.downcast_ref::<Tagged>(), message.downcast_ref::<UserDataChanged>()) {
      | (Some(stored), _) => stored.tags.iter().fold(fields(&stored.payload), |text, tag| format!("{text},{tag}")),
      | (None, Some(event)) => fields(event),
      | (None, None) => return Err(not_serializable()),
    };
    Ok(text.into_bytes())
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let mut fields = from_utf8(bytes).map_err(|_| not_serializable())?.split(',');
    let (Some(country_code), Some(Ok(age))) = (fields.next(), fields.next().map(str::parse)) else {
      return Err(not_serializable());
    };
    let payload = UserDataChanged { country_code: country_code.into(), age };
    let tags: BTreeSet<String> = fields.map(Into::into).collect();
    Ok(if tags.is_empty() { Message::new(payload) } else { Message::new(Tagged { payload, tags }) })
  }
}

fn not_serializable() -> SerializationError {
  SerializationError::new(SerializationErrorKind::NotSerializable, "not an event of this specification")
}

fn journal(event_adapters: EventAdapterSettings) -> PluginSettings {
  PluginSettings::new(|_, _| Ok(AsyncWriteJournal::props(InMemoryJournal::new))).with_event_adapters(event_adapters)
}

/// `EventAdapterSpec.scala:117-165`.
fn spec() -> FraktorSpec {
  let common = EventAdapterSettings::new()
    .with_adapter("age", |_| {
      Ok(EventAdapter::new(UserAgeTaggingAdapter { read: |stored| Message::new(stored.payload) }))
    })
    .with_adapter("replay-pass-through", |_| Ok(EventAdapter::new(UserAgeTaggingAdapter { read: Message::new })));
  let inmem = common.clone().with_binding(DOMAIN_EVENT, ["age"]).with_binding(JOURNAL_MODEL, ["age"]);
  let with_actor_system = EventAdapterSettings::new()
    .with_adapter("logging", |system| Ok(EventAdapter::new(LoggingAdapter::new(system))))
    .with_binding("java.lang.Object", ["logging"]);
  let replay_pass_through =
    common.with_binding(JOURNAL_MODEL, ["replay-pass-through"]).with_binding(DOMAIN_EVENT, ["replay-pass-through"]);
  let persistence = PersistenceSetup::new()
    .with_plugin(INMEM, journal(inmem))
    .with_default_journal(INMEM)
    .with_plugin(WITH_ACTOR_SYSTEM, journal(with_actor_system))
    .with_plugin(REPLAY_PASS_THROUGH, journal(replay_pass_through))
    .with_plugin(NO_ADAPTER, journal(EventAdapterSettings::new()))
    .with_plugin(SNAPSHOT_STORE, PluginSettings::new(|_, _| Ok(SnapshotStore::props(InMemorySnapshotStore::new))))
    .with_default_snapshot_store(SNAPSHOT_STORE);
  let serialization = SerializationSetup::new(|cx| {
    let types = cx.types();
    types.register_abstract(DOMAIN_EVENT);
    types.register_abstract(JOURNAL_MODEL);
    let stored = vec![types.register::<UserDataChanged>(USER_DATA_CHANGED), types.register::<Tagged>(TAGGED)];
    types.declare_subclass(USER_DATA_CHANGED, DOMAIN_EVENT);
    types.declare_subclass(TAGGED, JOURNAL_MODEL);
    vec![SerializerDetails::new("events", Arc::new(EventSerializer), stored)]
  });
  let setup = ActorSystemSetup::empty().with_setup(persistence).with_setup(serialization);
  FraktorSpec::with_setup("EventAdapterSpec", setup)
}

fn adapter(spec: &FraktorSpec, event: &Message, journal_id: &str) -> EventAdapter {
  let persistence = Persistence::get(&spec.system().downgrade()).expect("the extension");
  persistence.adapters_for(journal_id).expect("the adapters of the journal").for_event(event)
}

fn to_journal<T: Clone + 'static>(spec: &FraktorSpec, event: UserDataChanged, journal_id: &str) -> T {
  let event = Message::new(event);
  let stored = adapter(spec, &event, journal_id).to_journal(&event).expect("the event is adapted");
  stored.downcast_ref::<T>().expect("the type that the journal stores").clone()
}

fn from_journal(spec: &FraktorSpec, stored: Message, journal_id: &str) -> Vec<UserDataChanged> {
  let events = adapter(spec, &stored, journal_id).from_journal(&stored, "").expect("the event is adapted");
  events.iter().map(|event| event.downcast_ref::<UserDataChanged>().expect("a domain event").clone()).collect()
}

/// Persists an event and a text, stops the actor, and has a second one recover both.
fn recovered_by_a_second_actor(
  spec: &mut FraktorSpec,
  persistence_id: &'static str,
  journal: &'static str,
) -> TestProbe {
  let mut probe = TestProbe::new(spec.system_mut());
  let first = persister(spec, persistence_id, journal);
  probe.send(&first, user(64));
  probe.send(&first, String::from("hello"));
  assert_eq!(probe.expect_msg_type::<UserDataChanged>(), user(64));
  assert_eq!(probe.expect_msg_type::<String>(), "hello");
  stop(&mut probe, &first);
  let second = persister(spec, persistence_id, journal);
  probe.send(&second, GetState);
  probe
}

// EventAdapter must: wrap with tags
#[test]
fn wrap_with_tags() {
  assert_eq!(to_journal::<Tagged>(&spec(), user(42), INMEM), adult(user(42)));
}

// EventAdapter must: unwrap when reading
#[test]
fn unwrap_when_reading() {
  let spec = spec();
  let tagged = adult(user(42));
  assert_eq!(to_journal::<Tagged>(&spec, user(42), INMEM), tagged);
  assert_eq!(from_journal(&spec, Message::new(tagged), INMEM), [user(42)]);
}

// EventAdapter must: create adapter requiring ActorSystem
//
// The adapter returns each event as it is, as no adapter would do. Its log entries show that it ran.
#[test]
fn create_adapter_requiring_actor_system() {
  let mut spec = spec();
  let written = EventFilter::info().start("On its way to the journal: ").with_occurrences(1);
  let read = EventFilter::info().start("On its way out from the journal: ").with_occurrences(1);
  spec.filter_events(&[written, read], |spec| {
    assert_eq!(to_journal::<UserDataChanged>(spec, user(42), WITH_ACTOR_SYSTEM), user(42));
    assert_eq!(from_journal(spec, Message::new(user(42)), WITH_ACTOR_SYSTEM), [user(42)]);
  });
}

// EventAdapter must: store events after applying adapter
#[test]
fn store_events_after_applying_adapter() {
  let mut spec = spec();
  let mut probe = recovered_by_a_second_actor(&mut spec, "p1", REPLAY_PASS_THROUGH);
  assert_eq!(probe.expect_msg_type::<Tagged>(), adult(user(64)));
  assert_eq!(probe.expect_msg_type::<String>(), "hello");
}

// EventAdapter must: work when plugin defines no adapter
#[test]
fn work_when_plugin_defines_no_adapter() {
  let mut spec = spec();
  let mut probe = recovered_by_a_second_actor(&mut spec, "p2", NO_ADAPTER);
  assert_eq!(probe.expect_msg_type::<UserDataChanged>(), user(64));
  assert_eq!(probe.expect_msg_type::<String>(), "hello");
}
