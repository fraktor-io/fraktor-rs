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
//! `persistence/src/test/scala/org/apache/pekko/persistence/journal/InmemEventAdaptersSpec.scala`.
//!
//! All six cases are ported here. Pekko compares the classes of the adapters;
//! here each adapter tells which one it is by its manifest. The tests without a
//! case name pin what the journal relies on beyond the specification.

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, extension::ExtensionError, setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
  serialization::{setup::SerializationSetup, SerializationExtension},
};
use fraktor_persistence_kernel::adapter::{
  EventAdapter, EventAdapterSettings, EventAdapters, EventAdaptersError, ReadEventAdapter, WriteEventAdapter,
};

const MARKER: &str = "org.apache.pekko.persistence.journal.EventMarkerInterface";
const SAMPLE: &str = "org.apache.pekko.persistence.journal.SampleEvent";
const PRECISE: &str = "org.apache.pekko.persistence.journal.PreciseAdapterEvent";
const READ_ME: &str = "org.apache.pekko.persistence.journal.ReadMeEvent";
const WRITE_ME: &str = "org.apache.pekko.persistence.journal.WriteMeEvent";
const READ_ME_TWICE: &str = "org.apache.pekko.persistence.journal.ReadMeTwiceEvent";

struct SampleEvent;
struct PreciseAdapterEvent;
struct ReadMeEvent;
struct WriteMeEvent;
struct ReadMeTwiceEvent;
struct Unregistered;

/// Tells by its manifest which adapter of the specification it stands for.
struct Named(&'static str);

impl WriteEventAdapter for Named {
  fn manifest(&self, _: &Message) -> Result<String, ActorError> {
    Ok(self.0.into())
  }

  fn to_journal(&self, event: &Message) -> Result<Message, ActorError> {
    Ok(event.clone())
  }
}

impl ReadEventAdapter for Named {
  fn from_journal(&self, event: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    Ok(vec![event.clone()])
  }
}

/// Reads an event as its text behind a prefix.
struct Reader(&'static str);

impl ReadEventAdapter for Reader {
  fn from_journal(&self, event: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    Ok(vec![Message::new(format!("{}-{}", self.0, text(event)))])
  }
}

struct Writer;

impl WriteEventAdapter for Writer {
  fn manifest(&self, event: &Message) -> Result<String, ActorError> {
    Ok(format!("of-{}", text(event)))
  }

  fn to_journal(&self, event: &Message) -> Result<Message, ActorError> {
    Ok(Message::new(format!("to-{}", text(event))))
  }
}

struct Refusing;

impl ReadEventAdapter for Refusing {
  fn from_journal(&self, _: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    Err(ActorError::message("cannot read"))
  }
}

fn text(event: &Message) -> String {
  if event.downcast_ref::<ReadMeEvent>().is_some() {
    "ReadMeEvent()".into()
  } else if event.downcast_ref::<ReadMeTwiceEvent>().is_some() {
    "ReadMeTwiceEvent()".into()
  } else if event.downcast_ref::<WriteMeEvent>().is_some() {
    "WriteMeEvent()".into()
  } else {
    event.downcast_ref::<String>().expect("an event of this specification").clone()
  }
}

fn system() -> ActorSystem {
  let setup = SerializationSetup::new(|cx| {
    let types = cx.types();
    types.register_abstract(MARKER);
    types.register::<SampleEvent>(SAMPLE);
    types.register::<PreciseAdapterEvent>(PRECISE);
    types.declare_subclass(SAMPLE, MARKER);
    types.declare_subclass(PRECISE, MARKER);
    types.register::<ReadMeEvent>(READ_ME);
    types.register::<WriteMeEvent>(WRITE_ME);
    types.register::<ReadMeTwiceEvent>(READ_ME_TWICE);
    types.register::<i64>("java.lang.Long");
    types.register::<i32>("java.lang.Integer");
    Vec::new()
  });
  let boundary = Arc::new(ChannelBoundary::new());
  ActorSystem::with_setup("InmemEventAdaptersSpec", boundary, ActorSystemSetup::empty().with_setup(setup))
}

fn inmem_config() -> EventAdapterSettings {
  EventAdapterSettings::new()
    .with_adapter("example", |_| Ok(EventAdapter::new(Named("example"))))
    .with_adapter("marker", |_| Ok(EventAdapter::new(Named("marker"))))
    .with_adapter("precise", |_| Ok(EventAdapter::new(Named("precise"))))
    .with_adapter("reader", |_| Ok(EventAdapter::read_only(Reader("from"))))
    .with_adapter("writer", |_| Ok(EventAdapter::write_only(Writer)))
    .with_adapter("another-reader", |_| Ok(EventAdapter::read_only(Reader("again"))))
    .with_binding(MARKER, ["marker"])
    .with_binding("java.lang.String", ["example"])
    .with_binding(PRECISE, ["precise"])
    .with_binding(READ_ME, ["reader"])
    .with_binding(WRITE_ME, ["writer"])
    .with_binding(READ_ME_TWICE, ["reader", "another-reader"])
}

fn adapters(system: &ActorSystem, settings: &EventAdapterSettings) -> EventAdapters {
  EventAdapters::new(&system.downgrade(), settings).expect("the settings are complete")
}

fn failure(system: &ActorSystem, settings: &EventAdapterSettings) -> EventAdaptersError {
  EventAdapters::new(&system.downgrade(), settings).expect_err("the settings are not complete")
}

fn manifest(adapters: &EventAdapters, event: &Message) -> String {
  adapters.for_event(event).manifest(event).expect("the adapter has a manifest")
}

/// Writes `event` and reads it back, as the cases of the specification do.
fn round_trip(adapters: &EventAdapters, event: &Message) -> Vec<String> {
  let adapter = adapters.for_event(event);
  let stored = adapter.to_journal(event).expect("the event is written");
  let events = adapter.from_journal(&stored, "").expect("the event is read");
  events.iter().map(text).collect()
}

// EventAdapters must: parse configuration and resolve adapter definitions
#[test]
fn settings_resolve_adapter_definitions() {
  let system = system();
  let adapters = adapters(&system, &inmem_config());
  let serialization = system.extension(&SerializationExtension).expect("a serialization extension");
  let marker = serialization.types().by_name(MARKER).expect("a registered type");
  assert_eq!(adapters.get(marker).manifest(&Message::new(SampleEvent)).expect("a manifest"), "marker");
}

// EventAdapters must: pick the most specific adapter available
#[test]
fn the_most_specific_adapter_is_picked() {
  let system = system();
  let adapters = adapters(&system, &inmem_config());
  assert_eq!(manifest(&adapters, &Message::new(String::from("e"))), "example");
  assert_eq!(manifest(&adapters, &Message::new(SampleEvent)), "marker");
  assert_eq!(manifest(&adapters, &Message::new(PreciseAdapterEvent)), "precise");
  assert_eq!(format!("{:?}", adapters.for_event(&Message::new(1_i64))), "IdentityEventAdapter");
}

// EventAdapters must: fail with useful message when binding to not defined adapter
#[test]
fn a_binding_to_an_undefined_adapter_fails_with_a_useful_message() {
  let settings = EventAdapterSettings::new().with_binding("java.lang.Integer", ["undefined-adapter"]);
  let error = failure(&system(), &settings);
  assert!(matches!(&error, EventAdaptersError::UndefinedAdapter { adapter, .. } if adapter == "undefined-adapter"));
  let expected = "requirement failed: java.lang.Integer was bound to undefined event-adapter: undefined-adapter";
  assert!(error.to_string().starts_with(expected), "{error}");
}

// EventAdapters must: allow implementing only the read-side (ReadEventAdapter)
#[test]
fn an_adapter_may_only_read() {
  let system = system();
  let adapters = adapters(&system, &inmem_config());
  assert_eq!(round_trip(&adapters, &Message::new(ReadMeEvent)), ["from-ReadMeEvent()"]);
}

// EventAdapters must: allow implementing only the write-side (WriteEventAdapter)
#[test]
fn an_adapter_may_only_write() {
  let system = system();
  let adapters = adapters(&system, &inmem_config());
  assert_eq!(round_trip(&adapters, &Message::new(WriteMeEvent)), ["to-WriteMeEvent()"]);
}

// EventAdapters must: allow combining only the read-side (CombinedReadEventAdapter)
#[test]
fn several_adapters_of_one_type_all_read() {
  let system = system();
  let adapters = adapters(&system, &inmem_config());
  let events = round_trip(&adapters, &Message::new(ReadMeTwiceEvent));
  assert_eq!(events, ["from-ReadMeTwiceEvent()", "again-ReadMeTwiceEvent()"]);
}

#[test]
fn several_adapters_of_one_type_write_nothing_and_a_write_only_one_passes_the_event_on() {
  let system = system();
  let settings = inmem_config().with_binding(WRITE_ME, ["writer", "reader"]);
  let adapters = adapters(&system, &settings);
  let event = Message::new(WriteMeEvent);
  assert_eq!(manifest(&adapters, &event), "");
  assert_eq!(round_trip(&adapters, &event), ["WriteMeEvent()", "from-WriteMeEvent()"]);
}

#[test]
fn a_binding_of_a_supertype_that_comes_later_does_not_hide_the_specific_one() {
  let system = system();
  let settings = EventAdapterSettings::new()
    .with_adapter("marker", |_| Ok(EventAdapter::new(Named("marker"))))
    .with_adapter("precise", |_| Ok(EventAdapter::new(Named("precise"))))
    .with_adapter("all", |_| Ok(EventAdapter::new(Named("all"))));
  let bindings = [(MARKER, "marker"), (PRECISE, "precise"), ("java.lang.Object", "all")];
  for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
    let settings = order.iter().fold(settings.clone(), |settings, &index| {
      let (type_name, adapter) = bindings[index];
      settings.with_binding(type_name, [adapter])
    });
    let adapters = adapters(&system, &settings);
    assert_eq!(manifest(&adapters, &Message::new(PreciseAdapterEvent)), "precise", "{order:?}");
    assert_eq!(manifest(&adapters, &Message::new(SampleEvent)), "marker", "{order:?}");
    assert_eq!(manifest(&adapters, &Message::new(1_i64)), "all", "{order:?}");
    assert_eq!(manifest(&adapters, &Message::new(Unregistered)), "all", "{order:?}");
  }
}

#[test]
fn an_event_without_a_registered_type_is_not_adapted() {
  let system = system();
  let adapters = adapters(&system, &inmem_config());
  assert_eq!(manifest(&adapters, &Message::new(Unregistered)), "");
}

#[test]
fn a_binding_to_an_unknown_type_fails() {
  let settings = inmem_config().with_binding("example.Unknown", ["example"]);
  let error = failure(&system(), &settings);
  assert_eq!(error, ExtensionError::new("ClassNotFoundException", "example.Unknown").into());
}

#[test]
fn every_adapter_is_created_once_with_the_table_even_when_nothing_is_bound_to_it() {
  let system = system();
  let created = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&created);
  let settings = EventAdapterSettings::new().with_adapter("unused", move |_| {
    counted.fetch_add(1, Ordering::Relaxed);
    Ok(EventAdapter::read_only(Reader("from")))
  });
  let adapters = adapters(&system, &settings);
  assert_eq!(manifest(&adapters, &Message::new(ReadMeEvent)), "");
  assert_eq!(created.load(Ordering::Relaxed), 1);
}

#[test]
fn an_adapter_that_cannot_be_created_fails_the_table() {
  let settings = inmem_config().with_adapter("broken", |_| Err(ExtensionError::new("TestException", "no adapter")));
  let error = failure(&system(), &settings);
  assert_eq!(error, ExtensionError::new("TestException", "no adapter").into());
}

#[test]
fn a_failure_of_an_adapter_reaches_the_journal() {
  let combined = inmem_config()
    .with_adapter("refusing", |_| Ok(EventAdapter::read_only(Refusing)))
    .with_binding(READ_ME, ["reader", "refusing"]);
  let system = system();
  let event = Message::new(ReadMeEvent);
  let failed = adapters(&system, &combined).for_event(&event).from_journal(&event, "");
  assert_eq!(failed.err().map(|error| error.to_string()), Some("cannot read".to_string()));
}
