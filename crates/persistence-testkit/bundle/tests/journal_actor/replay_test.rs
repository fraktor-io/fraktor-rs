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

//! What the specifications of Pekko leave open about the replays of a journal (#2587).
//!
//! Pekko v2.0.0: `journal/AsyncWriteJournal.scala:86-87,100-224,327-422`,
//! `journal/WriteJournalBase.scala:36-40`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapterSettings, ReadEventAdapter},
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{
    protocol::{ReplayBatchResponse, ReplayControl, ReplayMessages, ReplayResponse, WriteResponse},
    AsyncWriteJournal, JournalSettings, ReplayFilterSettings,
  },
  replay::ReplayFilterMode::{self, Off, RepairByDiscardOld},
};
use fraktor_persistence_port::journal::JournalError;
use fraktor_persistence_testkit::{dilated, fault::JournalFault, memory::InMemoryJournal};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::{replay_all, text_of, write_up_to};

const JOURNAL: &str = "in-memory";
const PID: &str = "p";

/// Reads one event as two, and fails for the third.
struct Doubled;

impl ReadEventAdapter for Doubled {
  fn from_journal(&self, event: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    if event.downcast_ref::<String>().is_some_and(|text| text == "a-3") {
      return Err(JournalError::Rejected("no third event".into()).into());
    }
    Ok(vec![event.clone(), event.clone()])
  }
}

fn doubled(plugin: PluginSettings) -> PluginSettings {
  let adapters = EventAdapterSettings::new()
    .with_adapter("doubled", |_| Ok(EventAdapter::read_only(Doubled)))
    .with_binding("java.lang.Object", ["doubled"]);
  plugin.with_event_adapters(adapters)
}

/// A journal with four events, whose next replay does what `fault` says.
fn failing(fault: Option<JournalFault>) -> PluginSettings {
  PluginSettings::new(move |_, _| {
    let fault = fault.clone();
    Ok(AsyncWriteJournal::props(move || {
      let journal = InMemoryJournal::new();
      if let Some(fault) = fault.clone() {
        journal.inject_fault(fault);
      }
      journal
    }))
  })
}

struct Spec {
  spec: FraktorSpec,
  journal: ActorRef,
  receiver: TestProbe,
}

impl Spec {
  fn new(journal: PluginSettings, batch_size: u64, filter: ReplayFilterMode) -> Self {
    let filter = ReplayFilterSettings::new().with_mode(filter);
    let settings = JournalSettings::new().with_replay_batch_size(batch_size).with_replay_filter(filter);
    let setup = PersistenceSetup::new().with_plugin(JOURNAL, journal.with_journal(settings));
    let mut spec = FraktorSpec::with_setup("JournalReplay", ActorSystemSetup::empty().with_setup(setup));
    let persistence = Persistence::get(&spec.system().downgrade()).expect("the extension");
    let journal = persistence.journal_for(JOURNAL).expect("the journal");
    let mut writer = TestProbe::new(spec.system_mut());
    writer.send(&journal, write_up_to(4, PID, writer.ref_handle()));
    assert!(matches!(writer.expect_msg_type(), WriteResponse::WriteMessagesSuccessful));
    let receiver = TestProbe::new(spec.system_mut());
    Self { spec, journal, receiver }
  }

  fn start_in_batches(&self) {
    self.receiver.send(&self.journal, ReplayControl::WithBatching { actor_instance_id: 1 });
    self.receiver.send(&self.journal, replay_all(PID, self.receiver.ref_handle()));
  }

  fn replay(&self, max: u64) {
    let request = ReplayMessages { max, ..replay_all(PID, self.receiver.ref_handle()) };
    self.receiver.send(&self.journal, request);
  }

  fn responses<const N: usize>(&mut self) -> [String; N] {
    [(); N].map(|()| text_of(&self.receiver.expect_msg_type::<ReplayResponse>()))
  }

  fn batched(&mut self) -> ReplayResponse {
    self.receiver.expect_msg_type::<ReplayBatchResponse>().response
  }

  /// Receives the events of a batch and returns the number that acknowledges it.
  fn batch<const N: usize>(&mut self, events: [&str; N]) -> u64 {
    for event in events {
      assert_eq!(text_of(&self.batched()), event);
    }
    match self.batched() {
      | ReplayResponse::ReplayBatchReady { replay_id } => replay_id,
      | other => panic!("the batch has ended: {}", text_of(&other)),
    }
  }

  fn acknowledge(&self, replay_id: u64) {
    self.receiver.send(&self.journal, ReplayControl::BatchAck { replay_id });
  }

  fn expect_silence(&mut self) {
    self.receiver.expect_no_message(dilated(Duration::from_millis(100)));
  }
}

#[test]
fn a_replay_sends_all_events_of_an_adapter_and_fails_with_the_cause_of_its_failure() {
  let mut spec = Spec::new(doubled(failing(None)), 1000, Off);
  spec.replay(2);
  assert_eq!(spec.responses(), ["a-1", "a-1", "a-2", "a-2", "success 4"]);
  spec.replay(u64::MAX);
  let failure = format!("failure: {}", JournalError::Rejected("no third event".into()));
  assert_eq!(spec.responses(), ["a-1", "a-1", "a-2", "a-2", &failure]);
}

struct PanickingOnThird;

impl ReadEventAdapter for PanickingOnThird {
  fn from_journal(&self, event: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    assert!(!event.downcast_ref::<String>().is_some_and(|text| text == "a-3"), "read adapter boom");
    Ok(vec![event.clone()])
  }
}

#[test]
fn a_panicking_read_adapter_fails_the_replay_and_keeps_the_journal_alive() {
  let adapters = EventAdapterSettings::new()
    .with_adapter("panicking", |_| Ok(EventAdapter::read_only(PanickingOnThird)))
    .with_binding("java.lang.Object", ["panicking"]);
  let mut spec = Spec::new(failing(None).with_event_adapters(adapters), 1000, Off);
  spec.replay(u64::MAX);
  let [first, second, failed] = spec.responses();
  assert_eq!([&*first, &*second], ["a-1", "a-2"]);
  assert!(failed.starts_with("failure: ") && failed.contains("read adapter boom"), "{failed}");
  spec.replay(2);
  assert_eq!(spec.responses(), ["a-1", "a-2", "success 4"]);
}

#[test]
fn a_replay_fails_with_the_cause_of_the_journal() {
  let cause = JournalError::IoFailure("broken".into());
  let failure = format!("failure: {cause}");
  let mut spec = Spec::new(failing(Some(JournalFault::ReadHighestFail(cause.clone()))), 1000, RepairByDiscardOld);
  spec.replay(u64::MAX);
  assert_eq!(spec.responses(), [failure.as_str()]);

  // The filter hands over what it still has.
  let fault = JournalFault::ReplayFailAfter { prefix_len: 1, cause };
  let mut spec = Spec::new(failing(Some(fault)), 1000, RepairByDiscardOld);
  spec.replay(u64::MAX);
  assert_eq!(spec.responses(), ["a-1", &failure]);
}

#[test]
fn a_replay_in_batches_of_any_size_sends_what_one_replay_sends() {
  for batch_size in 1..=5 {
    for (max, expected) in [(1, 1), (3, 3), (u64::MAX, 4)] {
      let mut spec = Spec::new(failing(None), batch_size, Off);
      spec.receiver.send(&spec.journal, ReplayControl::WithBatching { actor_instance_id: 1 });
      spec.replay(max);
      let mut events = Vec::new();
      loop {
        match spec.batched() {
          | ReplayResponse::ReplayBatchReady { replay_id } => spec.acknowledge(replay_id),
          | ReplayResponse::RecoverySuccess { highest_sequence_nr } => break assert_eq!(highest_sequence_nr, 4),
          | response => events.push(text_of(&response)),
        }
      }
      let numbers: Vec<String> = (1..=expected).map(|number| format!("a-{number}")).collect();
      assert_eq!(events, numbers, "{max} events at most, by {batch_size}");
    }
  }
}

#[test]
fn a_replay_in_batches_ends_with_the_first_failure() {
  let cause = JournalError::IoFailure("broken".into());
  let failure = format!("failure: {cause}");
  let mut spec = Spec::new(failing(Some(JournalFault::ReplayFailAfter { prefix_len: 1, cause })), 2, Off);
  spec.start_in_batches();
  assert_eq!(text_of(&spec.batched()), "a-1");
  assert_eq!(text_of(&spec.batched()), failure);
  spec.expect_silence();
}

#[test]
fn only_the_persistent_actor_acknowledges_a_batch_and_only_once() {
  let mut spec = Spec::new(failing(None), 1, Off);
  spec.start_in_batches();
  let first = spec.batch(["a-1"]);
  let stranger = TestProbe::new(spec.spec.system_mut());
  stranger.send(&spec.journal, ReplayControl::BatchAck { replay_id: first });
  stranger.send(&spec.journal, ReplayControl::BatchCancel { replay_id: first });
  spec.expect_silence();

  spec.acknowledge(first);
  spec.acknowledge(first);
  assert_eq!(spec.batch(["a-2"]), first, "the replay keeps its number");
}

#[test]
fn a_cancelled_replay_does_not_go_on() {
  let mut spec = Spec::new(failing(None), 2, Off);
  spec.start_in_batches();
  let first = spec.batch(["a-1", "a-2"]);
  spec.receiver.send(&spec.journal, ReplayControl::Cancel);
  spec.acknowledge(first);
  spec.expect_silence();
}

#[test]
fn a_new_replay_of_an_actor_ends_its_old_one() {
  let mut spec = Spec::new(failing(None), 2, Off);
  spec.start_in_batches();
  let old = spec.batch(["a-1", "a-2"]);
  spec.start_in_batches();
  let new = spec.batch(["a-1", "a-2"]);
  assert_ne!(new, old);
  spec.acknowledge(old);
  spec.expect_silence();
  spec.acknowledge(new);
  assert_eq!([(); 3].map(|()| text_of(&spec.batched())), ["a-3", "a-4", "success 4"]);
}

#[test]
fn a_filter_holds_events_back_across_batches() {
  let mut spec = Spec::new(failing(None), 2, RepairByDiscardOld);
  spec.start_in_batches();
  let first = spec.batch([]);
  spec.acknowledge(first);
  assert_eq!([(); 5].map(|()| text_of(&spec.batched())), ["a-1", "a-2", "a-3", "a-4", "success 4"]);
}

#[test]
fn a_journal_with_empty_batches_does_not_start() {
  let settings = JournalSettings::new().with_replay_batch_size(0);
  let setup = PersistenceSetup::new().with_plugin(JOURNAL, failing(None).with_journal(settings));
  let mut spec = FraktorSpec::with_setup("JournalReplay", ActorSystemSetup::empty().with_setup(setup));
  let persistence = Persistence::get(&spec.system().downgrade()).expect("the extension");
  let journal = persistence.journal_for(JOURNAL).expect("the reference of the journal");
  let kit = spec.test_kit_mut();
  kit.watch(&journal);
  kit.expect_msg_terminated(dilated(Duration::from_secs(3)));
}
