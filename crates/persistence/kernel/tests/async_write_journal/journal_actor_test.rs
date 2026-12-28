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

//! What the specifications of Pekko leave open about the actor of a journal (#2587).
//!
//! Pekko v2.0.0: `journal/AsyncWriteJournal.scala:238-326,424-441`,
//! `journal/WriteJournalBase.scala`, `Persistence.scala:319-326,346-352`.

use std::{
  borrow::Cow,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, extension::ExtensionError, setup::ActorSystemSetup, supervision::ActorError},
  event::EventClass,
  message::Message,
  pattern::circuit_breaker::{config::CircuitBreakerSettings, error::CircuitBreakerOpenError},
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
    SerializerWithStringManifest,
  },
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapterSettings, WriteEventAdapter},
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{
    protocol::{
      AtomicWrite, DeleteMessagesFailure, DeleteMessagesSuccess, DeleteMessagesTo, NonPersistentRepr,
      PersistentEnvelope, WriteMessages, WriteResponse,
    },
    AsyncWriteJournal, AsyncWriteJournalError, JournalSettings,
  },
};
use fraktor_persistence_port::journal::JournalError;
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit_extension::TestTimeFactor};

use crate::controlled_journal::{repr_of, write_of, ControlledJournal};

const JOURNAL: &str = "my.journal";

/// An event without a serializer.
struct Unserializable;

fn plugin(journal: &ControlledJournal) -> PluginSettings {
  let journal = journal.clone();
  PluginSettings::new(move |_, _| {
    let journal = journal.clone();
    Ok(AsyncWriteJournal::props(move || journal.clone()))
  })
}

struct Spec {
  spec: FraktorSpec,
  store: ControlledJournal,
}

impl Spec {
  fn new(configure: impl FnOnce(PluginSettings) -> PluginSettings) -> Self {
    let store = ControlledJournal::new();
    let journal = configure(plugin(&store));
    Self::with(store, PersistenceSetup::new().with_plugin(JOURNAL, journal))
  }

  fn with(store: ControlledJournal, setup: PersistenceSetup) -> Self {
    let spec = FraktorSpec::with_setup("JournalActor", ActorSystemSetup::empty().with_setup(setup));
    Self { spec, store }
  }

  fn with_system_setup(store: ControlledJournal, setup: ActorSystemSetup) -> Self {
    let spec = FraktorSpec::with_setup("JournalActor", setup);
    Self { spec, store }
  }

  fn persistence(&self) -> Arc<Persistence> {
    Persistence::get(&self.spec.system().downgrade()).expect("the extension")
  }

  fn journal(&self) -> ActorRef {
    self.persistence().journal_for(JOURNAL).expect("the journal")
  }

  fn write(&self, messages: Vec<PersistentEnvelope>) {
    self.journal().tell(WriteMessages::new(messages, self.spec.test_actor(), 7), self.spec.test_actor());
  }

  /// Receives the next response in short form.
  fn response(&mut self) -> String {
    let instance_of = |id: i32| assert_eq!(id, 7, "the response repeats the incarnation");
    match self.spec.expect_msg_type::<WriteResponse>() {
      | WriteResponse::WriteMessagesSuccessful => "successful".into(),
      | WriteResponse::WriteMessagesFailed { cause, write_count } => format!("failed {write_count}: {cause}"),
      | WriteResponse::WriteMessageSuccess { persistent, actor_instance_id } => {
        instance_of(actor_instance_id);
        format!("stored {}", persistent.sequence_nr)
      },
      | WriteResponse::WriteMessageRejected { message, cause, actor_instance_id } => {
        instance_of(actor_instance_id);
        format!("rejected {}: {cause}", message.sequence_nr)
      },
      | WriteResponse::WriteMessageFailure { message, cause, actor_instance_id } => {
        instance_of(actor_instance_id);
        format!("not stored {}: {cause}", message.sequence_nr)
      },
      | WriteResponse::LoopMessageSuccess { message, actor_instance_id } => {
        instance_of(actor_instance_id);
        format!("looped {}", message.downcast_ref::<&str>().expect("a text"))
      },
    }
  }

  fn responses<const N: usize>(&mut self) -> [String; N] {
    [(); N].map(|()| self.response())
  }
}

fn event(sequence_nr: u64) -> PersistentEnvelope {
  write_of("p", sequence_nr, format!("event {sequence_nr}"))
}

fn deferred(text: &'static str) -> PersistentEnvelope {
  PersistentEnvelope::NonPersistent(NonPersistentRepr { payload: Message::new(text), sender: None })
}

fn unserializable(sequence_nr: u64) -> PersistentEnvelope {
  let repr = KernelArc::new(repr_of("p", sequence_nr, Message::new(Unserializable)));
  PersistentEnvelope::Atomic(AtomicWrite::new(vec![repr]).expect("one event"))
}

fn io_failure(text: &str) -> JournalError {
  JournalError::IoFailure(text.into())
}

#[test]
fn a_rejection_concerns_its_atomic_write_only() {
  let mut spec = Spec::new(|journal| journal);
  spec.store.end_write("p", Ok(vec![Ok(()), Err(JournalError::Rejected("full".into()))]));
  spec.write(vec![event(1), deferred("between"), event(2)]);
  assert_eq!(
    spec.responses(),
    ["successful", "stored 1", "looped between", "rejected 2: journal write rejected: full"]
  );
}

#[test]
fn a_failed_write_fails_all_events_but_no_deferred_message() {
  let mut spec = Spec::new(|journal| journal);
  spec.store.end_write("p", Err(io_failure("gone")));
  spec.write(vec![event(1), event(2), deferred("after")]);
  assert_eq!(
    spec.responses(),
    [
      "failed 2: journal I/O failure: gone",
      "not stored 1: journal I/O failure: gone",
      "not stored 2: journal I/O failure: gone",
      "looped after"
    ]
  );
}

#[test]
fn deferred_messages_alone_do_not_reach_the_journal() {
  let mut spec = Spec::new(|journal| journal);
  spec.write(vec![deferred("only")]);
  assert_eq!(spec.responses(), ["successful", "looped only"]);
  assert_eq!(spec.store.take_written().len(), 0);
}

#[test]
fn a_wrong_number_of_results_fails_the_write() {
  let mut spec = Spec::new(|journal| journal);
  spec.store.end_write("p", Ok(vec![Ok(())]));
  spec.write(vec![event(1), event(2)]);
  let WriteResponse::WriteMessagesFailed { cause, write_count: 2 } = spec.spec.expect_msg_type() else {
    panic!("the write fails");
  };
  let expected = AsyncWriteJournalError::InvalidNumberOfResults { expected: 2, actual: 1 };
  assert_eq!(cause.downcast_ref(), Some(&expected), "{cause}");
  assert!(cause.to_string().contains("Expected [2], but got [1]"), "{cause}");
}

/// `AsyncWriteJournal.scala:77`.
#[test]
fn a_journal_without_a_replay_batch_size_does_not_start() {
  let settings = JournalSettings::new().with_replay_batch_size(0);
  let setup = PersistenceSetup::new().with_plugin(JOURNAL, noted(&CreatedPaths::default()).with_journal(settings));
  let mut spec = Spec::with(ControlledJournal::new(), setup);
  let journal = spec.journal();
  let kit = spec.spec.test_kit_mut();
  kit.watch(&journal);
  let max = TestTimeFactor::from_env().dilated(Duration::from_secs(3));
  assert_eq!(kit.expect_msg_terminated(max).target(), &journal);
}

#[test]
fn an_event_that_cannot_be_serialized_is_rejected_and_the_others_are_written() {
  let mut spec = Spec::new(|journal| journal);
  spec.store.end_write("p", Ok(Vec::new()));
  spec.write(vec![event(1), unserializable(2), event(3)]);
  let [successful, first, second, third] = spec.responses();
  assert_eq!([&*successful, &*first, &*third], ["successful", "stored 1", "stored 3"]);
  assert!(second.starts_with("rejected 2: "), "{second}");
  let written = spec.store.take_written();
  let numbers: Vec<_> = written[0].iter().map(|batch| batch.lowest_sequence_nr()).collect();
  assert_eq!(numbers, [Some(1), Some(3)]);
}

struct Failing;

impl WriteEventAdapter for Failing {
  fn manifest(&self, _: &Message) -> Result<String, ActorError> {
    Ok("unused".into())
  }

  fn to_journal(&self, _: &Message) -> Result<Message, ActorError> {
    Err(ActorError::message("not today"))
  }
}

fn adapted(journal: PluginSettings, adapter: fn() -> EventAdapter) -> PluginSettings {
  let adapters = EventAdapterSettings::new()
    .with_adapter("adapter", move |_| Ok(adapter()))
    .with_binding("java.lang.Object", ["adapter"]);
  journal.with_event_adapters(adapters)
}

#[test]
fn a_failing_event_adapter_rejects_every_event_without_a_call_of_the_journal() {
  let mut spec = Spec::new(|journal| adapted(journal, || EventAdapter::write_only(Failing)));
  spec.write(vec![event(1), deferred("between"), event(2)]);
  assert_eq!(spec.responses(), ["successful", "rejected 1: not today", "looped between", "rejected 2: not today"]);
  assert_eq!(spec.store.take_written().len(), 0);
}

struct PanickingToJournal;

impl WriteEventAdapter for PanickingToJournal {
  fn manifest(&self, _: &Message) -> Result<String, ActorError> {
    Ok("unused".into())
  }

  fn to_journal(&self, _: &Message) -> Result<Message, ActorError> {
    panic!("adapter to_journal boom");
  }
}

struct PanickingManifest;

impl WriteEventAdapter for PanickingManifest {
  fn manifest(&self, _: &Message) -> Result<String, ActorError> {
    panic!("adapter manifest boom");
  }

  fn to_journal(&self, event: &Message) -> Result<Message, ActorError> {
    Ok(event.clone())
  }
}

#[test]
fn a_panicking_event_adapter_rejects_every_event_and_keeps_the_journal_alive() {
  for (adapter, reason) in [
    ((|| EventAdapter::write_only(PanickingToJournal)) as fn() -> EventAdapter, "adapter to_journal boom"),
    ((|| EventAdapter::write_only(PanickingManifest)) as fn() -> EventAdapter, "adapter manifest boom"),
  ] {
    let mut spec = Spec::new(|journal| adapted(journal, adapter));
    spec.write(vec![event(1), deferred("between"), event(2)]);
    let [successful, first, looped, second] = spec.responses();
    assert_eq!([&*successful, &*looped], ["successful", "looped between"]);
    assert!(first.starts_with("rejected 1: ") && first.contains(reason), "{first}");
    assert!(second.starts_with("rejected 2: ") && second.contains(reason), "{second}");
    assert_eq!(spec.store.take_written().len(), 0);
    spec.write(vec![deferred("still alive")]);
    assert_eq!(spec.responses(), ["successful", "looped still alive"]);
  }
}

struct Upgrading;

impl WriteEventAdapter for Upgrading {
  fn manifest(&self, event: &Message) -> Result<String, ActorError> {
    Ok(format!("of {}", event.downcast_ref::<String>().expect("the event of the actor")))
  }

  fn to_journal(&self, _: &Message) -> Result<Message, ActorError> {
    Ok(Message::new(String::from("upgraded")))
  }
}

#[test]
fn the_journal_stores_the_adapted_event_and_the_actor_gets_its_own_back() {
  let mut spec = Spec::new(|journal| adapted(journal, || EventAdapter::write_only(Upgrading)));
  spec.store.end_write("p", Ok(Vec::new()));
  spec.write(vec![event(1)]);
  assert_eq!(spec.response(), "successful");
  let WriteResponse::WriteMessageSuccess { persistent, .. } = spec.spec.expect_msg_type() else {
    panic!("the event is stored");
  };
  assert_eq!(persistent.payload.downcast_ref::<String>().map(String::as_str), Some("event 1"));
  let written = spec.store.take_written();
  let record = &written[0][0].records()[0];
  assert_eq!((record.adapter_manifest.as_ref(), record.payload.as_slice()), ("of event 1", &b"upgraded"[..]));
}

#[test]
fn an_open_breaker_fails_writes_without_a_call_and_a_bypass_goes_past_it() {
  let breaker = CircuitBreakerSettings::new(1, Duration::from_secs(10), Duration::from_secs(600));
  let mut spec = Spec::new(|journal| journal.with_journal(JournalSettings::new().with_circuit_breaker(breaker)));
  spec.store.end_write("p", Err(io_failure("gone")));
  spec.write(vec![event(1)]);
  assert_eq!(spec.responses::<2>()[0], "failed 1: journal I/O failure: gone");
  assert_eq!(spec.store.take_written().len(), 1);

  spec.write(vec![event(2)]);
  let WriteResponse::WriteMessagesFailed { cause, .. } = spec.spec.expect_msg_type() else {
    panic!("the breaker is open");
  };
  assert!(cause.is::<CircuitBreakerOpenError>(), "{cause}");
  spec.response();
  assert_eq!(spec.store.take_written().len(), 0);

  spec.store.end_write("p", Ok(Vec::new()));
  let bypassing = WriteMessages::new(vec![event(3)], spec.spec.test_actor(), 7).with_bypass_circuit_breaker(true);
  spec.journal().tell(bypassing, spec.spec.test_actor());
  assert_eq!(spec.responses(), ["successful", "stored 3"]);
}

#[test]
fn a_deletion_is_answered_and_then_published() {
  let store = ControlledJournal::new();
  let setup = PersistenceSetup::new().with_published_plugin_commands().with_plugin(JOURNAL, plugin(&store));
  let mut spec = Spec::with(store, setup);
  let test_actor = spec.spec.test_actor();
  spec.spec.system().event_stream().subscribe(Some(test_actor.clone()), EventClass::of::<DeleteMessagesTo>());
  let delete = DeleteMessagesTo { persistence_id: "p".into(), to_sequence_nr: 5, persistent_actor: test_actor.clone() };

  spec.store.end_deletion("p", Ok(()));
  spec.journal().tell(delete.clone(), test_actor.clone());
  assert_eq!(spec.spec.expect_msg_type::<DeleteMessagesSuccess>(), DeleteMessagesSuccess { to_sequence_nr: 5 });
  assert_eq!(spec.spec.expect_msg_type::<DeleteMessagesTo>().to_sequence_nr, 5);

  spec.store.end_deletion("p", Err(io_failure("gone")));
  spec.journal().tell(delete, test_actor);
  let failure = spec.spec.expect_msg_type::<DeleteMessagesFailure>();
  assert_eq!((failure.to_sequence_nr, failure.cause.to_string()), (5, "journal I/O failure: gone".into()));
  assert_eq!(spec.spec.expect_msg_type::<DeleteMessagesTo>().persistence_id, "p");
}

/// The paths whose plugins were created.
type CreatedPaths = Arc<Mutex<Vec<String>>>;

/// A plugin that notes when it is created.
fn noted(created: &CreatedPaths) -> PluginSettings {
  let created = Arc::clone(created);
  PluginSettings::new(move |_, path| {
    created.lock().expect("the paths").push(path.to_owned());
    Ok(AsyncWriteJournal::props(ControlledJournal::new))
  })
}

/// Pekko's plugins look for themselves among the paths that were looked up before
/// them, and start those on the way.
#[test]
fn a_journal_that_starts_creates_the_plugins_looked_up_before_it() {
  let created = CreatedPaths::default();
  let setup = ["earlier", JOURNAL, "later"]
    .into_iter()
    .fold(PersistenceSetup::new(), |setup, path| setup.with_plugin(path, noted(&created)));
  let mut spec = Spec::with(ControlledJournal::new(), setup);
  let persistence = spec.persistence();
  for path in ["earlier", JOURNAL, "later"] {
    persistence.adapters_for(path).expect("the adapters");
  }
  assert!(created.lock().expect("the paths").is_empty(), "event adapters need no plugin");
  spec.write(vec![deferred("started")]);
  assert_eq!(spec.responses(), ["successful", "looped started"]);
  assert_eq!(*created.lock().expect("the paths"), [JOURNAL, "earlier"]);
}

#[test]
fn a_journal_behind_a_path_that_cannot_be_created_stops() {
  let broken = PluginSettings::new(|_, path| Err(ExtensionError::new("ClassNotFoundException", path)));
  let journal = noted(&CreatedPaths::default());
  let setup = PersistenceSetup::new().with_plugin("broken", broken).with_plugin(JOURNAL, journal);
  let mut spec = Spec::with(ControlledJournal::new(), setup);
  let persistence = spec.persistence();
  persistence.journal_for("broken").expect_err("the plugin cannot be created");
  let journal = persistence.journal_for(JOURNAL).expect("the lookup itself succeeds");
  let kit = spec.spec.test_kit_mut();
  kit.watch(&journal);
  assert_eq!(kit.expect_msg_terminated(Duration::from_secs(3)).target(), &journal);
}

struct PanicToBinaryEvent;
struct PanicManifestEvent;

struct PanicToBinarySerializer;

impl Serializer for PanicToBinarySerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(401)
  }

  fn class_name(&self) -> &str {
    "spec.PanicToBinarySerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    panic!("serializer to_binary boom");
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(SerializationError::new(SerializationErrorKind::NotSerializable, "unused"))
  }
}

struct PanicManifestSerializer;

impl Serializer for PanicManifestSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(402)
  }

  fn class_name(&self) -> &str {
    "spec.PanicManifestSerializer"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(b"ok".to_vec())
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(SerializationError::new(SerializationErrorKind::NotSerializable, "unused"))
  }

  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    Some(self)
  }
}

impl SerializerWithStringManifest for PanicManifestSerializer {
  fn manifest(&self, _message: &Message) -> Cow<'static, str> {
    panic!("serializer manifest boom");
  }

  fn deserialize_binary_with_manifest(
    &self,
    _bytes: &[u8],
    _manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(SerializationError::new(SerializationErrorKind::NotSerializable, "unused"))
  }
}

fn panicking_serializer_setup(store: &ControlledJournal) -> ActorSystemSetup {
  let breaker = CircuitBreakerSettings::new(1, Duration::from_secs(10), Duration::from_secs(600));
  let persistence = PersistenceSetup::new()
    .with_plugin(JOURNAL, plugin(store).with_journal(JournalSettings::new().with_circuit_breaker(breaker)));
  let serialization = SerializationSetup::new(|cx| {
    let to_bin_ty = cx.types().register::<PanicToBinaryEvent>("spec.PanicToBinaryEvent");
    let manifest_ty = cx.types().register::<PanicManifestEvent>("spec.PanicManifestEvent");
    vec![
      SerializerDetails::new("panic-to-binary", KernelArc::new(PanicToBinarySerializer), vec![to_bin_ty]),
      SerializerDetails::new("panic-manifest", KernelArc::new(PanicManifestSerializer), vec![manifest_ty]),
    ]
  });
  ActorSystemSetup::empty().with_setup(persistence).with_setup(serialization)
}

#[test]
fn serializer_panics_are_isolated_per_atomic_write_without_tripping_breaker() {
  let store = ControlledJournal::new();
  let mut spec = Spec::with_system_setup(store.clone(), panicking_serializer_setup(&store));
  spec.store.end_write("p", Ok(Vec::new()));

  // Multi-event AtomicWrite whose second event panics in `to_binary`: whole AtomicWrite is
  // rejected.
  let multi_panicking = PersistentEnvelope::Atomic(
    AtomicWrite::new(vec![
      KernelArc::new(repr_of("p", 2, Message::new(String::from("healthy-inside-bad-atomic")))),
      KernelArc::new(repr_of("p", 3, Message::new(PanicToBinaryEvent))),
    ])
    .expect("two events"),
  );
  let manifest_panicking = PersistentEnvelope::Atomic(
    AtomicWrite::new(vec![KernelArc::new(repr_of("p", 4, Message::new(PanicManifestEvent)))]).expect("one event"),
  );

  spec.write(vec![event(1), multi_panicking, deferred("between"), manifest_panicking, event(5)]);
  let [successful, first, second, third, looped, fourth, fifth] = spec.responses();
  assert_eq!([&*successful, &*first, &*looped, &*fifth], ["successful", "stored 1", "looped between", "stored 5"]);
  assert!(second.starts_with("rejected 2: ") && second.contains("serializer to_binary boom"), "{second}");
  assert!(third.starts_with("rejected 3: ") && third.contains("serializer to_binary boom"), "{third}");
  assert!(fourth.starts_with("rejected 4: ") && fourth.contains("serializer manifest boom"), "{fourth}");

  let written = spec.store.take_written();
  assert_eq!(written.len(), 1);
  let numbers: Vec<_> = written[0].iter().map(|batch| batch.lowest_sequence_nr()).collect();
  assert_eq!(numbers, [Some(1), Some(5)]);

  // Circuit breaker has max_failures = 1 and must still be closed for subsequent writes.
  spec.store.end_write("p", Ok(Vec::new()));
  spec.write(vec![event(6)]);
  assert_eq!(spec.responses(), ["successful", "stored 6"]);
}

#[test]
fn all_panicking_serializers_skip_journal_call_and_keep_breaker_closed() {
  let store = ControlledJournal::new();
  let mut spec = Spec::with_system_setup(store.clone(), panicking_serializer_setup(&store));

  let to_bin_panicking = PersistentEnvelope::Atomic(
    AtomicWrite::new(vec![KernelArc::new(repr_of("p", 1, Message::new(PanicToBinaryEvent)))]).expect("one event"),
  );
  let manifest_panicking = PersistentEnvelope::Atomic(
    AtomicWrite::new(vec![KernelArc::new(repr_of("p", 2, Message::new(PanicManifestEvent)))]).expect("one event"),
  );

  spec.write(vec![to_bin_panicking, manifest_panicking]);
  let [successful, first, second] = spec.responses();
  assert_eq!(successful, "successful");
  assert!(first.starts_with("rejected 1: ") && first.contains("serializer to_binary boom"), "{first}");
  assert!(second.starts_with("rejected 2: ") && second.contains("serializer manifest boom"), "{second}");
  assert_eq!(spec.store.take_written().len(), 0);

  // Breaker still closed after all-rejected batch.
  spec.store.end_write("p", Ok(Vec::new()));
  spec.write(vec![event(3)]);
  assert_eq!(spec.responses(), ["successful", "stored 3"]);
}
