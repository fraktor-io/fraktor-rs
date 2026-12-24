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
//! `persistence-tck/src/main/scala/org/apache/pekko/persistence/journal/JournalSpec.scala`
//! for the journal in memory.
//!
//! The optional case "return metadata" is left out: the journal does not store
//! metadata, and its flag is off by default. "serialize events" has no payload of its
//! own here, because every event of the other cases goes through its serializer.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup},
  event::EventClass,
  message::Message,
  sync::Arc,
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{
    protocol::{
      AtomicWrite, DeleteMessagesSuccess, DeleteMessagesTo, PersistentEnvelope, ReplayMessages, ReplayResponse,
      WriteMessages, WriteResponse,
    },
    AsyncWriteJournal,
  },
};
use fraktor_persistence_testkit::{dilated, memory::InMemoryJournal};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::{repr_of, text_of};

const PID: &str = "p-1";
const JOURNAL: &str = "in-memory";
const MAX: u64 = u64::MAX;

/// A journal that has the events 1 to 5.
struct Spec {
  spec: FraktorSpec,
  journal: ActorRef,
  receiver: TestProbe,
}

impl Spec {
  fn new() -> Self {
    let journal = PluginSettings::new(|_, _| Ok(AsyncWriteJournal::props(InMemoryJournal::new)));
    let setup = PersistenceSetup::new()
      .with_plugin(JOURNAL, journal)
      .with_default_journal(JOURNAL)
      .with_published_plugin_commands();
    let mut spec = FraktorSpec::with_setup("JournalSpec", ActorSystemSetup::empty().with_setup(setup));
    let persistence = Persistence::get(&spec.system().downgrade()).expect("the extension");
    let journal = persistence.journal_for("").expect("the journal");
    let receiver = TestProbe::new(spec.system_mut());
    let mut spec = Self { spec, journal, receiver };
    spec.write_five();
    spec
  }

  /// Writes the last two events in one atomic write.
  fn write_five(&mut self) {
    let mut probe = TestProbe::new(self.spec.system_mut());
    let sender = TestProbe::new(self.spec.system_mut()).ref_handle();
    let write = |numbers: &[u64]| {
      let events = numbers.iter().map(|nr| repr_of(PID, *nr, Some(sender.clone()))).collect();
      PersistentEnvelope::Atomic(AtomicWrite::new(events).expect("events of one actor"))
    };
    let messages = vec![write(&[1]), write(&[2]), write(&[3]), write(&[4, 5])];
    self.journal.tell(WriteMessages::new(messages, probe.ref_handle(), 1), self.spec.test_actor());
    assert!(matches!(probe.expect_msg_type(), WriteResponse::WriteMessagesSuccessful));
    for sequence_nr in 1..=5 {
      let WriteResponse::WriteMessageSuccess { persistent, .. } = probe.expect_msg_type() else {
        panic!("event {sequence_nr} is stored");
      };
      assert_eq!((persistent.sequence_nr, persistent.persistence_id.as_str()), (sequence_nr, PID));
      assert_eq!(persistent.sender.as_ref(), Some(&sender));
    }
  }

  fn replay(&self, persistence_id: &str, (from_sequence_nr, to_sequence_nr): (u64, u64), max: u64) {
    let (persistence_id, persistent_actor) = (persistence_id.into(), self.receiver.ref_handle());
    let request = ReplayMessages { from_sequence_nr, to_sequence_nr, max, persistence_id, persistent_actor };
    self.journal.tell(request, self.spec.test_actor());
  }

  fn expect(&mut self, events: impl IntoIterator<Item = u64>, highest: u64) {
    let events = events.into_iter().map(|sequence_nr| format!("a-{sequence_nr}"));
    for expected in events.chain([format!("success {highest}")]) {
      assert_eq!(text_of(&self.receiver.expect_msg_type::<ReplayResponse>()), expected);
    }
  }

  fn delete_up_to(&mut self, to_sequence_nr: u64) {
    let mut probe = TestProbe::new(self.spec.system_mut());
    let request = DeleteMessagesTo { persistence_id: PID.into(), to_sequence_nr, persistent_actor: probe.ref_handle() };
    self.journal.tell(request, self.spec.test_actor());
    assert_eq!(probe.expect_msg_type::<DeleteMessagesSuccess>().to_sequence_nr, to_sequence_nr);
  }
}

/// Replays `window` of the events 1 to 5 and expects `events`.
fn replays(window: (u64, u64), max: u64, events: impl IntoIterator<Item = u64>) {
  let mut spec = Spec::new();
  spec.replay(PID, window, max);
  spec.expect(events, 5);
}

/// The same after the events 1 to 3 are deleted.
fn replays_after_deletion(window: (u64, u64), events: impl IntoIterator<Item = u64>) {
  let mut spec = Spec::new();
  spec.delete_up_to(3);
  spec.replay(PID, window, MAX);
  spec.expect(events, 5);
}

// A journal must: replay all messages
#[test]
fn replay_all_messages() {
  replays((1, MAX), MAX, 1..=5);
}

// A journal must: replay messages using a lower sequence number bound
#[test]
fn replay_messages_using_a_lower_sequence_number_bound() {
  replays((3, MAX), MAX, 3..=5);
}

// A journal must: replay messages using an upper sequence number bound
#[test]
fn replay_messages_using_an_upper_sequence_number_bound() {
  replays((1, 3), MAX, 1..=3);
}

// A journal must: replay messages using a count limit
#[test]
fn replay_messages_using_a_count_limit() {
  replays((1, MAX), 3, 1..=3);
}

// A journal must: replay messages using a lower and upper sequence number bound
#[test]
fn replay_messages_using_a_lower_and_upper_sequence_number_bound() {
  replays((2, 3), MAX, 2..=3);
}

// A journal must: replay messages using a lower and upper sequence number bound and a count limit
#[test]
fn replay_messages_using_a_lower_and_upper_sequence_number_bound_and_a_count_limit() {
  replays((2, 5), 2, 2..=3);
}

// A journal must: replay a single if lower sequence number bound equals upper sequence number bound
#[test]
fn replay_a_single_message_if_lower_sequence_number_bound_equals_upper_sequence_number_bound() {
  replays((2, 2), MAX, [2]);
}

// A journal must: replay a single message if count limit equals 1
#[test]
fn replay_a_single_message_if_count_limit_equals_1() {
  replays((2, 4), 1, [2]);
}

// A journal must: not replay messages if count limit equals 0
#[test]
fn not_replay_messages_if_count_limit_equals_0() {
  replays((2, 4), 0, []);
}

// A journal must: not replay messages if lower sequence number bound is greater than upper sequence
// number bound
#[test]
fn not_replay_messages_if_lower_sequence_number_bound_is_greater_than_upper_sequence_number_bound() {
  replays((3, 2), MAX, []);
}

// A journal must: not replay messages if the persistent actor has not yet written messages
#[test]
fn not_replay_messages_if_the_persistent_actor_has_not_yet_written_messages() {
  let mut spec = Spec::new();
  spec.replay("non-existing-pid", (0, MAX), MAX);
  spec.expect([], 0);
}

// A journal must: not replay permanently deleted messages (range deletion)
#[test]
fn not_replay_permanently_deleted_messages() {
  let mut spec = Spec::new();
  let mut receiver = TestProbe::new(spec.spec.system_mut());
  let mut published = TestProbe::new(spec.spec.system_mut());
  let commands = EventClass::of::<DeleteMessagesTo>();
  assert!(spec.spec.system().event_stream().subscribe(Some(published.ref_handle()), commands));
  let request =
    DeleteMessagesTo { persistence_id: PID.into(), to_sequence_nr: 3, persistent_actor: receiver.ref_handle() };
  spec.journal.tell(request, spec.spec.test_actor());
  let command = published.expect_msg_type::<DeleteMessagesTo>();
  assert_eq!((command.persistence_id.as_str(), command.to_sequence_nr), (PID, 3));
  assert_eq!(receiver.expect_msg_type::<DeleteMessagesSuccess>().to_sequence_nr, 3);

  spec.replay(PID, (1, MAX), MAX);
  spec.expect(4..=5, 5);
  receiver.expect_no_message(dilated(Duration::from_millis(200)));
}

// A journal must: not reset highestSequenceNr after message deletion
#[test]
fn not_reset_the_highest_sequence_nr_after_message_deletion() {
  let mut spec = Spec::new();
  spec.replay(PID, (0, MAX), MAX);
  spec.expect(1..=5, 5);
  spec.delete_up_to(3);
  spec.replay(PID, (0, MAX), MAX);
  spec.expect(4..=5, 5);
}

// A journal must: not reset highestSequenceNr after journal cleanup
#[test]
fn not_reset_the_highest_sequence_nr_after_journal_cleanup() {
  let mut spec = Spec::new();
  spec.replay(PID, (0, MAX), MAX);
  spec.expect(1..=5, 5);
  spec.delete_up_to(MAX);
  spec.replay(PID, (0, MAX), MAX);
  spec.expect([], 5);
}

// A journal must: replay all surviving messages when the lower bound equals the last deleted
// sequence number
#[test]
fn replay_all_surviving_messages_when_the_lower_bound_equals_the_last_deleted_sequence_number() {
  replays_after_deletion((3, MAX), 4..=5);
}

// A journal must: return only recovery success when the upper bound falls within a deleted prefix
#[test]
fn return_only_recovery_success_when_the_upper_bound_falls_within_a_deleted_prefix() {
  replays_after_deletion((1, 2), []);
}

// A journal must: return only recovery success when the upper bound equals the last deleted
// sequence number
#[test]
fn return_only_recovery_success_when_the_upper_bound_equals_the_last_deleted_sequence_number() {
  replays_after_deletion((1, 3), []);
}

// A journal must: replay from the first surviving message when the lower bound equals the first
// surviving sequence number
#[test]
fn replay_from_the_first_surviving_message_when_the_lower_bound_equals_its_sequence_number() {
  replays_after_deletion((4, MAX), 4..=5);
}

// A Journal optionally may: replay surviving messages within bounds when the replay window spans a
// deleted prefix
#[test]
fn replay_surviving_messages_within_bounds_when_the_replay_window_spans_a_deleted_prefix() {
  replays_after_deletion((1, 4), [4]);
}

/// An event without a serializer.
struct NotSerializable;

// A Journal optionally may: reject non-serializable events
#[test]
fn reject_non_serializable_events() {
  let mut spec = Spec::new();
  let mut probe = TestProbe::new(spec.spec.system_mut());
  let messages = (6..=8).map(|sequence_nr| {
    let mut repr = PersistentRepr::clone(&repr_of(PID, sequence_nr, None));
    if sequence_nr == 7 {
      repr.payload = Message::new(NotSerializable);
    }
    PersistentEnvelope::Atomic(AtomicWrite::new(vec![Arc::new(repr)]).expect("one event"))
  });
  let request = WriteMessages::new(messages.collect(), probe.ref_handle(), 1);
  spec.journal.tell(request, spec.spec.test_actor());

  assert!(matches!(probe.expect_msg_type(), WriteResponse::WriteMessagesSuccessful));
  let outcomes = [(); 3].map(|()| match probe.expect_msg_type() {
    | WriteResponse::WriteMessageSuccess { persistent, .. } => ("stored", persistent.sequence_nr),
    | WriteResponse::WriteMessageRejected { message, .. } => ("rejected", message.sequence_nr),
    | _ => ("other", 0),
  });
  assert_eq!(outcomes, [("stored", 6), ("rejected", 7), ("stored", 8)]);
}
