// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `EventSourcedBehaviorSignalSpec.scala:42-214` over a journal that refuses the events that ask for it.

use std::{
  future::{ready, Future},
  pin::Pin,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behavior};
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
  snapshot::{NoSnapshotStore, SnapshotStore},
};
use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};
use fraktor_persistence_testkit::memory::InMemoryJournal;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
  EventAdapter,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use serde::{Deserialize, Serialize};

const JOURNAL_PLUGIN: &str = "signal-test-journal";
const SNAPSHOT_PLUGIN: &str = "pekko.persistence.no-snapshot-store";
const MAX: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
enum Command {
  Increment,
  IncrementWithReject,
  IncrementWithFailure,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
struct Incremented {
  delta: u64,
  should_reject: bool,
  should_fail: bool,
}

/// Stores an event as text, so that the journal can read its flags.
struct JsonAdapter;

impl EventAdapter<Incremented> for JsonAdapter {
  fn adapt_to_journal(&self, event: &Incremented) -> Message {
    Message::new(serde_json::to_string(event).expect("an event is valid JSON"))
  }

  fn adapt_from_journal(&self, payload: &Message, _: &str) -> Result<Vec<Incremented>, ActorError> {
    let text = payload.downcast_ref::<String>().ok_or_else(|| ActorError::message("not a string"))?;
    serde_json::from_str(text).map(|event| vec![event]).map_err(|cause| ActorError::message(cause.to_string()))
  }
}

/// Checks the flags of the events to determine whether to reject or fail a write.
#[derive(Default)]
struct SignalTestJournal {
  inner: InMemoryJournal,
}

fn event(record: &JournalRecord) -> Incremented {
  serde_json::from_slice(&record.payload).expect("a stored event")
}

impl JournalPort for SignalTestJournal {
  type DeleteFuture<'a> = <InMemoryJournal as JournalPort>::DeleteFuture<'a>;
  type HighestSeqNrFuture<'a> = <InMemoryJournal as JournalPort>::HighestSeqNrFuture<'a>;
  type ReplayFuture<'a> = <InMemoryJournal as JournalPort>::ReplayFuture<'a>;
  type WriteFuture<'a> = Pin<Box<dyn Future<Output = WriteResult> + Send + 'a>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let any = |flag: fn(Incremented) -> bool| batches.iter().flat_map(|b| b.records()).any(|r| flag(event(r)));
    if any(|event| event.should_reject) {
      let rejected = || Err(JournalError::Rejected("Journal rejected the event".into()));
      Box::pin(ready(Ok(batches.iter().map(|_| rejected()).collect())))
    } else if any(|event| event.should_fail) {
      Box::pin(ready(Err(JournalError::IoFailure("Journal failed to persist the event".into()))))
    } else {
      Box::pin(self.inner.write_messages(batches))
    }
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    self.inner.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback)
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    self.inner.delete_messages_to(persistence_id, to_sequence_nr)
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    self.inner.read_highest_sequence_nr(persistence_id, from_sequence_nr)
  }
}

fn test_kit() -> ActorTestKit {
  let journal = PluginSettings::new(|_, _| Ok(AsyncWriteJournal::props(SignalTestJournal::default)));
  let snapshots = PluginSettings::new(|_, _| Ok(SnapshotStore::props(NoSnapshotStore::new)));
  let persistence = PersistenceSetup::new()
    .with_plugin(JOURNAL_PLUGIN, journal)
    .with_default_journal(JOURNAL_PLUGIN)
    .with_plugin(SNAPSHOT_PLUGIN, snapshots);
  ActorTestKit::with_setup("EventSourcedBehaviorSignalSpec", ActorSystemSetup::empty().with_setup(persistence))
}

fn signal_tracking_behavior(signal_probe: ActorRef<String>) -> Behavior<Command> {
  EventSourcedBehavior::new(
    "signal-test-1",
    0,
    |_: &u64, command: &Command| {
      let incremented = Incremented { delta: 1, ..Incremented::default() };
      Effect::persist(match command {
        | Command::Increment => incremented,
        | Command::IncrementWithReject => Incremented { should_reject: true, ..incremented },
        | Command::IncrementWithFailure => Incremented { should_fail: true, ..incremented },
      })
    },
    |value: u64, event: &Incremented| value + event.delta,
  )
  .event_adapter(JsonAdapter)
  .receive_signal(move |_, signal, _| {
    let EffectorSignal::Persistence(signal) = signal else { return Ok(false) };
    signal_probe.tell(match signal {
      | EventSourcedSignal::RecoveryCompleted => "RecoveryCompleted".to_owned(),
      | EventSourcedSignal::JournalPersistRejected(failure) => format!("JournalPersistRejected: {failure}"),
      | EventSourcedSignal::JournalPersistFailed(failure) => format!("JournalPersistFailed: {failure}"),
      | _ => return Ok(false),
    });
    Ok(true)
  })
  .into_behavior()
}

/// Sends `command` to a recovered actor, and lets `check` look at the signals that follow.
fn after(command: Command, check: impl FnOnce(&ActorTestKit, &TestProbe<String>)) {
  let kit = test_kit();
  let signal_probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(signal_tracking_behavior(signal_probe.actor_ref().clone()));
  signal_probe.expect_message("RecoveryCompleted".to_owned());
  actor.tell(command);
  check(&kit, &signal_probe);
}

/// `EventSourcedBehaviorSignalSpec.scala:154-172`. The signal carries the error of the journal itself
/// (`Running.scala:853`), whose text starts with its kind.
#[test]
fn receive_journal_persist_rejected_signal_when_journal_rejects_events() {
  after(Command::IncrementWithReject, |_, signals| {
    let failure = JournalError::Rejected("Journal rejected the event".into());
    signals.expect_message_within(MAX, format!("JournalPersistRejected: {failure}"));
  });
}

/// `EventSourcedBehaviorSignalSpec.scala:174-192`. The signal carries the error of the journal itself
/// (`Running.scala:863`), whose text starts with its kind.
#[test]
fn receive_journal_persist_failed_signal_when_journal_fails_to_persist_events() {
  after(Command::IncrementWithFailure, |_, signals| {
    let failure = JournalError::IoFailure("Journal failed to persist the event".into());
    signals.expect_message_within(MAX, format!("JournalPersistFailed: {failure}"));
  });
}

/// `EventSourcedBehaviorSignalSpec.scala:194-212`.
#[test]
fn receive_no_signal_when_journal_doesnt_fail() {
  after(Command::Increment, |kit, signals| {
    signals.expect_no_message_within(kit.test_kit_settings().dilated(MAX));
  });
}
