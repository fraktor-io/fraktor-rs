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
//! `persistence/src/test/scala/org/apache/pekko/persistence/journal/ReplayFilterSpec.scala`.
//!
//! All cases are ported here.

use alloc::{format, string::String, vec::Vec};
use core::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  message::Message,
  sync::Arc,
};
use fraktor_persistence_domain::journal::ReplayFilterConfigError;
use fraktor_testkit::{
  event_filter::EventFilter, fraktorspec::FraktorSpec, test_kit::TestProbe, test_kit_extension::TestTimeFactor,
};

use super::ReplayFilter;
use crate::{
  adapter::PersistentRepr,
  journal::{
    protocol::{ReplayControl, ReplayResponse},
    ReplayFilterError, ReplayFilterSettings,
  },
  replay::ReplayFilterMode::{self, Fail, RepairByDiscardOld, Warn},
};

const NO_WRITER: &str = "";
const A: &str = "writer-A";
const B: &str = "writer-B";
const C: &str = "writer-C";

const SUCCESS: ReplayResponse = ReplayResponse::RecoverySuccess { highest_sequence_nr: 15 };

/// An event by its sequence number and its writer.
type Event = (u64, &'static str);

fn replayed((sequence_nr, writer): Event) -> ReplayResponse {
  ReplayResponse::ReplayedMessage(Arc::new(PersistentRepr {
    persistence_id: "p1".into(),
    sequence_nr,
    writer_uuid: writer.into(),
    timestamp_millis: 0,
    manifest: Arc::default(),
    tags: Vec::new(),
    deleted: false,
    payload: Message::new(sequence_nr),
    sender: None,
  }))
}

/// A response in short form.
fn text_of(response: &ReplayResponse) -> String {
  match response {
    | ReplayResponse::ReplayedMessage(event) => format!("{} {}", event.sequence_nr, event.writer_uuid),
    | ReplayResponse::ReplayBatchReady { replay_id } => format!("ready {replay_id}"),
    | ReplayResponse::RecoverySuccess { highest_sequence_nr } => format!("success {highest_sequence_nr}"),
    | ReplayResponse::ReplayMessagesFailure { cause } => format!("failure: {cause}"),
  }
}

struct Spec {
  spec: FraktorSpec,
  filter: ActorRef,
}

impl Spec {
  fn new(mode: ReplayFilterMode, window_size: usize) -> Self {
    Self::with_debug(mode, window_size, false)
  }

  fn with_debug(mode: ReplayFilterMode, window_size: usize, debug: bool) -> Self {
    let mut spec = FraktorSpec::new("ReplayFilterSpec");
    let settings = ReplayFilterSettings::new()
      .with_mode(mode)
      .with_window_size(window_size)
      .with_max_old_writers(10)
      .with_debug(debug);
    let props = ReplayFilter::props(spec.test_actor(), settings, None).expect("the recipe of the filter");
    let filter = spec.system_mut().actor_of(props);
    Self { spec, filter }
  }

  fn send(&self, response: ReplayResponse) {
    self.filter.tell(response, self.spec.test_actor());
  }

  /// Replays `events` to their end.
  fn replay(&self, events: &[Event]) {
    events.iter().for_each(|event| self.send(replayed(*event)));
    self.send(SUCCESS);
  }

  fn expect(&mut self, response: &ReplayResponse) {
    assert_eq!(text_of(&self.spec.expect_msg_type()), text_of(response));
  }

  fn expect_all(&mut self, events: &[Event]) {
    events.iter().for_each(|event| self.expect(&replayed(*event)));
    self.expect(&SUCCESS);
  }

  fn expect_failure(&mut self) {
    let ReplayResponse::ReplayMessagesFailure { cause } = self.spec.expect_msg_type() else {
      panic!("the filter fails the replay");
    };
    assert!(matches!(cause.downcast_ref(), Some(ReplayFilterError::InvalidEvent { .. })), "{cause}");
  }

  fn expect_stopped(&mut self) {
    let kit = self.spec.test_kit_mut();
    kit.watch(&self.filter);
    let max = TestTimeFactor::from_env().dilated(Duration::from_secs(3));
    assert_eq!(kit.expect_msg_terminated(max).target(), &self.filter);
  }
}

/// Runs a replay of `events`, which logs `issues` warnings, and expects `passed`.
fn warns(mode: ReplayFilterMode, issues: usize, events: &[Event], passed: &[Event]) {
  let mut spec = Spec::new(mode, 100);
  let filter = spec.filter.clone();
  let warning = EventFilter::warning().start("Invalid replayed event").with_occurrences(issues);
  spec.spec.intercept(&warning, |kit| {
    for event in events {
      filter.tell(replayed(*event), kit.test_actor());
    }
    filter.tell(SUCCESS, kit.test_actor());
    for event in passed {
      assert_eq!(text_of(&kit.expect_msg_type()), text_of(&replayed(*event)));
    }
    assert_eq!(text_of(&kit.expect_msg_type()), text_of(&SUCCESS));
  });
}

/// Runs a replay of `events`, which logs one error and fails.
fn fails(events: &[Event]) {
  let mut spec = Spec::new(Fail, 100);
  let filter = spec.filter.clone();
  let error = EventFilter::error().start("Invalid replayed event").with_occurrences(1);
  spec.spec.intercept(&error, |kit| {
    for event in events {
      filter.tell(replayed(*event), kit.test_actor());
    }
    filter.tell(SUCCESS, kit.test_actor());
    let ReplayResponse::ReplayMessagesFailure { cause } = kit.expect_msg_type() else {
      panic!("the filter fails the replay");
    };
    assert!(matches!(cause.downcast_ref(), Some(ReplayFilterError::InvalidEvent { .. })), "{cause}");
  });
}

// ReplayFilter in RepairByDiscardOld mode must: pass on all replayed messages and then stop
#[test]
fn repair_passes_on_all_replayed_messages_and_then_stops() {
  let mut spec = Spec::new(RepairByDiscardOld, 2);
  let events = [(13, A), (14, A), (15, A)];
  spec.replay(&events);
  spec.expect_all(&events);
  spec.expect_stopped();
}

// ReplayFilter in RepairByDiscardOld mode must: pass on all replayed messages (when previously no
// writer id was given, but now is) and then stop
#[test]
fn repair_passes_on_all_replayed_messages_when_writer_ids_begin_later() {
  let mut spec = Spec::with_debug(RepairByDiscardOld, 2, true);
  let events = [(13, NO_WRITER), (14, NO_WRITER), (15, A)];
  spec.replay(&events);
  spec.expect_all(&events);
  spec.expect_stopped();
}

// ReplayFilter in RepairByDiscardOld mode must: pass on all replayed messages when switching writer
#[test]
fn repair_passes_on_all_replayed_messages_when_switching_writer() {
  let mut spec = Spec::new(RepairByDiscardOld, 100);
  let events = [(13, A), (14, A), (15, B)];
  spec.replay(&events);
  spec.expect_all(&events);
}

// ReplayFilter in RepairByDiscardOld mode must: discard message with same seqNo from old
// overlapping writer
#[test]
fn repair_discards_a_message_with_the_same_number_from_an_old_overlapping_writer() {
  warns(RepairByDiscardOld, 1, &[(13, A), (14, A), (15, A), (15, B)], &[(13, A), (14, A), (15, B)]);
}

// ReplayFilter in RepairByDiscardOld mode must: discard messages from old writer after switching
// writer
#[test]
fn repair_discards_messages_from_an_old_writer_after_switching_writer() {
  warns(RepairByDiscardOld, 2, &[(13, A), (14, A), (15, B), (15, A), (16, A)], &[(13, A), (14, A), (15, B)]);
}

const SEVERAL_WRITERS: [Event; 7] = [(13, A), (14, B), (15, C), (14, A), (15, A), (15, B), (16, C)];

// ReplayFilter in RepairByDiscardOld mode must: discard messages from several old writers
#[test]
fn repair_discards_messages_from_several_old_writers() {
  warns(RepairByDiscardOld, 3, &SEVERAL_WRITERS, &[(13, A), (14, B), (15, C), (16, C)]);
}

// ReplayFilter in Fail mode must: keep its buffer and writer state across bounded replay batches
#[test]
fn fail_keeps_its_buffer_and_writer_state_across_bounded_replay_batches() {
  let mut spec = Spec::new(Fail, 100);
  let mut journal = TestProbe::new(spec.spec.system_mut());
  let ready = ReplayResponse::ReplayBatchReady { replay_id: 1 };
  journal.send(&spec.filter, replayed((13, A)));
  journal.send(&spec.filter, replayed((14, B)));
  journal.send(&spec.filter, ready.clone());
  // The marker overtakes the two events, which the filter still holds back.
  spec.expect(&ready);

  let filter = spec.filter.clone();
  let error = EventFilter::error().start("Invalid replayed event").with_occurrences(1);
  spec.spec.intercept(&error, |_| journal.send(&filter, replayed((14, A))));
  spec.expect_failure();
  // The filter ends the replay when the journal has finished the batch.
  journal.send(&spec.filter, ready);
  assert_eq!(journal.expect_msg_type::<ReplayControl>(), ReplayControl::BatchCancel { replay_id: 1 });
  spec.expect_stopped();
}

// ReplayFilter in Fail mode must: fail when message with same seqNo from old overlapping writer
#[test]
fn fail_fails_on_a_message_with_the_same_number_from_an_old_overlapping_writer() {
  fails(&[(13, A), (14, A), (15, A), (15, B)]);
}

// ReplayFilter in Fail mode must: fail when messages from old writer after switching writer
#[test]
fn fail_fails_on_messages_from_an_old_writer_after_switching_writer() {
  fails(&[(13, A), (14, A), (15, B), (15, A), (16, A)]);
}

// ReplayFilter in Warn mode must: warn about message with same seqNo from old overlapping writer
#[test]
fn warn_warns_about_a_message_with_the_same_number_from_an_old_overlapping_writer() {
  let events = [(13, A), (14, A), (15, A), (15, B)];
  warns(Warn, 1, &events, &events);
}

// ReplayFilter in Warn mode must: warn about messages from old writer after switching writer
#[test]
fn warn_warns_about_messages_from_an_old_writer_after_switching_writer() {
  let events = [(13, A), (14, A), (15, B), (15, A), (16, A)];
  warns(Warn, 2, &events, &events);
}

// ReplayFilter in Warn mode must: warn about messages from several old writers
#[test]
fn warn_warns_about_messages_from_several_old_writers() {
  warns(Warn, 3, &SEVERAL_WRITERS, &SEVERAL_WRITERS);
}

// Not in the specification of Pekko: `ReplayFilter.scala:40-42,85-89,92-103`.

#[test]
fn a_full_window_lets_the_oldest_event_go_when_the_next_one_arrives() {
  let mut spec = Spec::new(RepairByDiscardOld, 2);
  spec.send(replayed((13, A)));
  spec.send(replayed((14, A)));
  spec.send(ReplayResponse::ReplayBatchReady { replay_id: 1 });
  spec.expect(&ReplayResponse::ReplayBatchReady { replay_id: 1 });
  spec.send(replayed((15, A)));
  spec.expect(&replayed((13, A)));
}

#[test]
fn a_number_that_goes_back_within_one_writer_is_invalid() {
  warns(RepairByDiscardOld, 1, &[(13, A), (15, A), (14, A), (15, A)], &[(13, A), (15, A), (15, A)]);
}

#[test]
fn a_filter_without_a_window_or_old_writers_or_a_mode_cannot_start() {
  let settings = ReplayFilterSettings::new();
  let refused: [(_, ActorError); 3] = [
    (settings.with_window_size(0), ReplayFilterConfigError::ZeroWindowSize.into()),
    (settings.with_max_old_writers(0), ReplayFilterConfigError::ZeroMaxOldWriters.into()),
    (settings.with_mode(ReplayFilterMode::Off), ReplayFilterError::ModeDisabled.into()),
  ];
  let spec = FraktorSpec::new("ReplayFilterSpec");
  for (settings, expected) in refused {
    let error = ReplayFilter::props(spec.test_actor(), settings, None).err().expect("the settings are refused");
    assert_eq!(error.downcast_ref::<ReplayFilterConfigError>(), expected.downcast_ref());
    assert_eq!(error.downcast_ref::<ReplayFilterError>(), expected.downcast_ref());
  }
}
