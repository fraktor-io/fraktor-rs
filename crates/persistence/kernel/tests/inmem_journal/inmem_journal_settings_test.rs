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

//! What the in-memory journal does beyond `InmemJournalSpec.scala` (`InmemJournal.scala:92-137`).

use std::{ptr, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  message::Message,
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapterSettings, PersistentRepr, WriteEventAdapter},
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{
    inmem::{
      protocol::{MessageWithMeta, ReplayWithMeta},
      InmemJournal, InmemJournalOperation, InmemJournalSettings,
    },
    protocol::{AtomicWrite, PersistentEnvelope, ReplayMessages, ReplayResponse, WriteMessages, WriteResponse},
  },
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit_extension::TestTimeFactor};

use crate::inmem_journal_support::{
  expect_delete, expect_write, inmem_spec, persistent_actor, Cmd, Delete, Evt, Failed, PersistAll, Unregistered,
  UNREADABLE,
};

fn configured(settings: InmemJournalSettings) -> PersistenceSetup {
  let plugin = PluginSettings::new(move |_, _| Ok(InmemJournal::props(settings)));
  PersistenceSetup::new().with_plugin(InmemJournal::PLUGIN_ID, plugin)
}

/// `test-serialization = on`.
fn verifying() -> PersistenceSetup {
  configured(InmemJournalSettings::new().with_test_serialization(true))
}

fn journal(spec: &FraktorSpec) -> ActorRef {
  let persistence = Persistence::get(&spec.system().downgrade()).expect("the extension");
  persistence.journal_for("").expect("the in-memory journal")
}

/// Replays all events of `id` and checks the highest number at the end.
fn replayed(spec: &mut FraktorSpec, id: &str, highest: u64) -> Vec<KernelArc<PersistentRepr>> {
  let replay = ReplayMessages {
    from_sequence_nr: 1,
    to_sequence_nr: u64::MAX,
    max: u64::MAX,
    persistence_id: id.into(),
    persistent_actor: spec.test_actor(),
  };
  journal(spec).tell(replay, spec.test_actor());
  let mut events = Vec::new();
  loop {
    match spec.expect_msg_type() {
      | ReplayResponse::ReplayedMessage(event) => events.push(event),
      | ReplayResponse::RecoverySuccess { highest_sequence_nr } => {
        assert_eq!(highest_sequence_nr, highest);
        return events;
      },
      | _ => panic!("the replay succeeds"),
    }
  }
}

fn published(spec: &mut FraktorSpec) -> Message {
  let InmemJournalOperation::Write { event, .. } = spec.expect_msg_type() else {
    panic!("the journal publishes a write");
  };
  event
}

fn repr(sequence_nr: u64, payload: Message, tags: &[&str]) -> KernelArc<PersistentRepr> {
  KernelArc::new(PersistentRepr {
    persistence_id: "p1".into(),
    sequence_nr,
    writer_uuid: "writer".into(),
    timestamp_millis: 0,
    manifest: Default::default(),
    tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
    deleted: false,
    payload,
    sender: None,
  })
}

/// Sends the writes, one atomic write for each entry, straight to the journal.
fn write(spec: &FraktorSpec, writes: Vec<Vec<KernelArc<PersistentRepr>>>) {
  let writes = writes.into_iter().map(|events| PersistentEnvelope::Atomic(AtomicWrite::new(events).expect("events")));
  journal(spec).tell(WriteMessages::new(writes.collect(), spec.test_actor(), 1), spec.test_actor());
}

/// `reference.conf:268-269`, `InmemJournal.scala:76-80`.
#[test]
fn the_default_settings_serialize_nothing_and_delay_nothing() {
  let settings = InmemJournalSettings::default();
  assert_eq!(settings, InmemJournalSettings::new());
  assert_eq!((settings.test_serialization(), settings.delay_writes()), (false, Duration::ZERO));
}

/// `test-serialization = off`: the event itself is published and comes back, not a copy of it.
#[test]
fn an_event_without_a_serializer_is_stored_published_and_replayed_as_the_same_object() {
  let mut spec = inmem_spec(PersistenceSetup::new());
  let event = Arc::new(Unregistered);
  let p1 = persistent_actor(&mut spec, "p1");
  p1.tell(PersistAll(vec![Message::new(Arc::clone(&event))]), spec.test_actor());
  let is_the_event = |message: &Message| message.downcast_ref().is_some_and(|found| Arc::ptr_eq(found, &event));
  assert!(is_the_event(&published(&mut spec)));
  let events = replayed(&mut spec, "p1", 1);
  assert_eq!(events.len(), 1);
  assert!(is_the_event(&events[0].payload));
}

/// `test-serialization = off`: nothing reads the event back, so nobody notices that this fails.
#[test]
fn an_event_that_cannot_be_read_back_is_stored_unless_serialization_is_tested() {
  let mut spec = inmem_spec(PersistenceSetup::new());
  let p1 = persistent_actor(&mut spec, "p1");
  p1.tell(Cmd(UNREADABLE), spec.test_actor());
  expect_write(&mut spec, UNREADABLE, "p1", 1);
  assert_eq!(replayed(&mut spec, "p1", 1)[0].payload.downcast_ref(), Some(&Evt(UNREADABLE.into())));
}

/// `test-serialization = on`: the check changes nothing for a good event, and the original is published.
#[test]
fn a_tested_event_is_published_and_stored_as_the_original() {
  let mut spec = inmem_spec(verifying());
  let event = Message::new(Evt("A".into()));
  let original = ptr::from_ref(event.downcast_ref::<Evt>().expect("the event"));
  let is_original = |message: &Message| message.downcast_ref::<Evt>().is_some_and(|found| ptr::eq(found, original));
  let p1 = persistent_actor(&mut spec, "p1");
  p1.tell(PersistAll(vec![event]), spec.test_actor());
  assert!(is_original(&published(&mut spec)));
  assert!(is_original(&replayed(&mut spec, "p1", 1)[0].payload));
}

/// `test-serialization = on` (`InmemJournal.scala:107-110,152-160`): the write fails and is not rejected,
/// so the persistent actor stops.
#[test]
fn an_event_that_does_not_survive_the_test_fails_its_write_and_is_neither_stored_nor_published() {
  for (event, reason) in
    [(Message::new(Unregistered), "Unregistered"), (Message::new(Evt(UNREADABLE.into())), UNREADABLE)]
  {
    let mut spec = inmem_spec(verifying());
    let p1 = persistent_actor(&mut spec, "p1");
    spec.test_kit_mut().watch(&p1);
    p1.tell(PersistAll(vec![event]), spec.test_actor());
    let Failed(cause) = spec.expect_msg_type();
    assert!(cause.contains(reason), "{cause}");
    let max = TestTimeFactor::from_env().dilated(Duration::from_secs(3));
    spec.test_kit_mut().expect_msg_terminated(max);
    assert!(replayed(&mut spec, "p1", 0).is_empty());
  }
}

/// `InmemJournal.scala:94-101`: each event is tested, stored and published before the next one, so a
/// failure leaves the events before it in place, also those of the same atomic write. All writes of the
/// request fail.
#[test]
fn a_failure_keeps_the_events_before_it() {
  let mut spec = inmem_spec(verifying());
  let event = |number, text: &str| repr(number, Message::new(Evt(text.into())), &[]);
  write(&spec, vec![vec![event(1, "A")], vec![event(2, "B"), event(3, UNREADABLE)], vec![event(4, "D")]]);
  expect_write(&mut spec, "A", "p1", 1);
  expect_write(&mut spec, "B", "p1", 2);
  assert!(matches!(spec.expect_msg_type(), WriteResponse::WriteMessagesFailed { write_count: 3, .. }));
  for number in 1..=4 {
    let WriteResponse::WriteMessageFailure { message, .. } = spec.expect_msg_type() else {
      panic!("event {number} fails");
    };
    assert_eq!(message.sequence_nr, number);
  }
  let numbers: Vec<_> = replayed(&mut spec, "p1", 2).iter().map(|event| event.sequence_nr).collect();
  assert_eq!(numbers, [1, 2]);
}

struct Upgrading;

impl WriteEventAdapter for Upgrading {
  fn manifest(&self, _: &Message) -> Result<String, ActorError> {
    Ok("v2".into())
  }

  fn to_journal(&self, _: &Message) -> Result<Message, ActorError> {
    Ok(Message::new(Evt("upgraded".into())))
  }
}

/// `WriteJournalBase.scala:43-59`: the journal gets what the event adapter has written.
#[test]
fn the_journal_publishes_and_stores_the_adapted_event() {
  let adapters = EventAdapterSettings::new()
    .with_adapter("adapter", |_| Ok(EventAdapter::write_only(Upgrading)))
    .with_binding("java.lang.Object", ["adapter"]);
  let plugin = InmemJournal::plugin_settings().with_event_adapters(adapters);
  let mut spec = inmem_spec(PersistenceSetup::new().with_plugin(InmemJournal::PLUGIN_ID, plugin));
  let p1 = persistent_actor(&mut spec, "p1");
  p1.tell(Cmd("A"), spec.test_actor());
  expect_write(&mut spec, "upgraded", "p1", 1);
  let events = replayed(&mut spec, "p1", 1);
  assert_eq!((events[0].payload.downcast_ref(), &*events[0].manifest), (Some(&Evt("upgraded".into())), "v2"));
}

/// `InmemJournal.scala:101,174-176`: the operation has the tags and the stored event has not.
#[test]
fn the_tags_of_an_event_are_published_and_not_stored() {
  let mut spec = inmem_spec(PersistenceSetup::new());
  write(&spec, vec![vec![repr(1, Message::new(Evt("A".into())), &["red"])]]);
  let InmemJournalOperation::Write { tags, .. } = spec.expect_msg_type() else {
    panic!("the journal publishes the write");
  };
  assert_eq!(tags, ["red"]);
  assert!(matches!(spec.expect_msg_type(), WriteResponse::WriteMessagesSuccessful));
  assert!(matches!(spec.expect_msg_type(), WriteResponse::WriteMessageSuccess { .. }));
  assert!(replayed(&mut spec, "p1", 1)[0].tags.is_empty());
}

/// `InmemJournal.scala:139-150`.
#[test]
fn a_replay_with_metadata_sends_the_events_and_then_the_highest_number() {
  let mut spec = inmem_spec(PersistenceSetup::new());
  let p1 = persistent_actor(&mut spec, "p1");
  for (number, text) in [(1, "A"), (2, "B"), (3, "C")] {
    p1.tell(Cmd(text), spec.test_actor());
    expect_write(&mut spec, text, "p1", number);
  }
  for (id, max, expected, highest) in
    [("p1", 1, &[2][..], 3), ("p1", 9, &[2, 3], 3), ("p1", 0, &[], 3), ("p2", 9, &[], 0)]
  {
    let replay = ReplayWithMeta {
      from_sequence_nr: 2,
      to_sequence_nr: u64::MAX,
      max,
      persistence_id: id.into(),
      reply_to: spec.test_actor(),
    };
    journal(&spec).tell(replay, spec.test_actor());
    for number in expected {
      let MessageWithMeta { persistent, meta } = spec.expect_msg_type();
      assert_eq!((persistent.sequence_nr, meta.is_none()), (*number, true));
    }
    let ReplayResponse::RecoverySuccess { highest_sequence_nr } = spec.expect_msg_type() else {
      panic!("the replay ends");
    };
    assert_eq!(highest_sequence_nr, highest);
  }
}

#[test]
fn a_deletion_stops_at_the_highest_number_and_does_not_lower_it() {
  let mut spec = inmem_spec(PersistenceSetup::new());
  let p1 = persistent_actor(&mut spec, "p1");
  p1.tell(Cmd("A"), spec.test_actor());
  p1.tell(Cmd("B"), spec.test_actor());
  p1.tell(Delete(u64::MAX), spec.test_actor());
  p1.tell(Cmd("C"), spec.test_actor());
  expect_write(&mut spec, "A", "p1", 1);
  expect_write(&mut spec, "B", "p1", 2);
  expect_delete(&mut spec, "p1", 2);
  expect_write(&mut spec, "C", "p1", 3);

  let events = replayed(&mut spec, "p1", 3);
  assert_eq!(events.len(), 1);
  assert_eq!((events[0].payload.downcast_ref(), events[0].sequence_nr), (Some(&Evt("C".into())), 3));
  assert!(events[0].timestamp_millis > 0, "the journal notes when it stored the event");
}

#[test]
fn a_delayed_write_is_published_at_once_and_answered_later() {
  let delay = TestTimeFactor::from_env().dilated(Duration::from_millis(400));
  let mut spec = inmem_spec(configured(InmemJournalSettings::new().with_delay_writes(delay)));
  let p1 = persistent_actor(&mut spec, "p1");
  p1.tell(Cmd("A"), spec.test_actor());
  p1.tell(Cmd("B"), spec.test_actor());
  expect_write(&mut spec, "A", "p1", 1);
  // The actor gets to its second command after the journal has answered the first one.
  spec.test_kit_mut().expect_no_message(delay / 4);
  expect_write(&mut spec, "B", "p1", 2);
}

/// `InmemJournal.scala:92-106,139-150`: the journal stores in its turn, and only the answer waits. The next
/// message in its mailbox sees the events.
#[test]
fn a_message_behind_a_delayed_write_sees_its_events() {
  let delay = TestTimeFactor::from_env().dilated(Duration::from_millis(400));
  let mut spec = inmem_spec(configured(InmemJournalSettings::new().with_delay_writes(delay)));
  let events = (1..=2).map(|number| repr(number, Message::new(Evt("A".into())), &[])).collect();
  write(&spec, vec![events]);
  let replay = ReplayWithMeta {
    from_sequence_nr: 1,
    to_sequence_nr: u64::MAX,
    max: u64::MAX,
    persistence_id: "p1".into(),
    reply_to: spec.test_actor(),
  };
  journal(&spec).tell(replay, spec.test_actor());

  published(&mut spec);
  published(&mut spec);
  for number in 1..=2 {
    assert_eq!(spec.expect_msg_type::<MessageWithMeta>().persistent.sequence_nr, number);
  }
  let end = spec.expect_msg_type();
  assert!(matches!(end, ReplayResponse::RecoverySuccess { highest_sequence_nr: 2 }));
  assert!(matches!(spec.expect_msg_type(), WriteResponse::WriteMessagesSuccessful));
}
