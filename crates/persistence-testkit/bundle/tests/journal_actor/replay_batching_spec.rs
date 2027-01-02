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

//! Port of Pekko v2.0.0
//! `persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorReplayBatchingSpec.scala`.
//!
//! The three cases that talk to the journal directly are ported here. The others need
//! the actor `PersistentActor`, which is not ported yet:
//!
//! - "acknowledge each bounded replay batch before the journal produces the next batch"
//! - "preserve the total replayMax limit across batches"
//! - "advance across empty sequence number ranges caused by deleted events"

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, error::IllegalStateError, setup::ActorSystemSetup, ActorIdentity, Identify, PoisonPill,
  },
  event::EventClass,
};
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{
    protocol::{ReplayBatchResponse, ReplayControl, ReplayMessages, ReplayResponse, WriteMessages, WriteResponse},
    AsyncWriteJournal, JournalSettings, ReplayFilterSettings,
  },
  replay::ReplayFilterMode,
};
use fraktor_persistence_testkit::{dilated, fault::WakeGate, memory::InMemoryJournal};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::{
  replay_all,
  stepping_journal::{SteppingJournal, Token, TokenConsumed},
  text_of, write_up_to,
};

const JOURNAL: &str = "stepping-inmem";

fn spec_with(journal: PluginSettings) -> (FraktorSpec, ActorRef) {
  let filter = ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off);
  let settings = JournalSettings::new().with_replay_batch_size(2).with_replay_filter(filter);
  let setup =
    PersistenceSetup::new().with_plugin(JOURNAL, journal.with_journal(settings)).with_published_plugin_commands();
  let spec = FraktorSpec::with_setup("PersistentActorReplayBatchingSpec", ActorSystemSetup::empty().with_setup(setup));
  let journal = Persistence::get(&spec.system().downgrade()).expect("the extension").journal_for(JOURNAL);
  (spec, journal.expect("the journal"))
}

/// Lets the journal do one operation, and waits for its end.
fn step(spec: &mut FraktorSpec, journal: &ActorRef) {
  let mut probe = TestProbe::new(spec.system_mut());
  probe.send(journal, Token);
  probe.expect_msg_type::<TokenConsumed>();
}

fn persist(spec: &mut FraktorSpec, journal: &ActorRef, persistence_id: &str, last: u64) {
  let mut probe = TestProbe::new(spec.system_mut());
  let request: WriteMessages = write_up_to(last, persistence_id, probe.ref_handle());
  probe.send(journal, request);
  step(spec, journal);
  assert!(matches!(probe.expect_msg_type(), WriteResponse::WriteMessagesSuccessful));
}

fn next_response(spec: &FraktorSpec, receiver: &mut TestProbe, actor_instance_id: i32) -> ReplayResponse {
  let wrapped = receiver.expect_msg_type::<ReplayBatchResponse>();
  assert_eq!(wrapped.actor_instance_id, actor_instance_id);
  assert_eq!(*receiver.last_message().sender(), spec.system().dead_letters());
  wrapped.response
}

fn expect_batch(spec: &FraktorSpec, receiver: &mut TestProbe, events: [&str; 2]) -> u64 {
  for event in events {
    assert_eq!(text_of(&next_response(spec, receiver, 17)), event);
  }
  match next_response(spec, receiver, 17) {
    | ReplayResponse::ReplayBatchReady { replay_id } => replay_id,
    | other => panic!("the batch has ended: {}", text_of(&other)),
  }
}

// A PersistentActor recovery should: prevent the journal from producing another batch before
// acknowledgement
#[test]
fn prevent_the_journal_from_producing_another_batch_before_acknowledgement() {
  let (mut spec, journal) = spec_with(PluginSettings::new(|_, _| Ok(SteppingJournal::props())));
  let persistence_id = "withheld-batch-ack";
  persist(&mut spec, &journal, persistence_id, 5);

  let mut receiver = TestProbe::new(spec.system_mut());
  receiver.send(&journal, ReplayControl::WithBatching { actor_instance_id: 17 });
  receiver.send(&journal, replay_all(persistence_id, receiver.ref_handle()));
  step(&mut spec, &journal); // read highest sequence number
  step(&mut spec, &journal); // replay 1-2
  let first_batch = expect_batch(&spec, &mut receiver, ["a-1", "a-2"]);

  // Make a token available, but withhold the acknowledgement. No second replay call may start.
  let mut token = TestProbe::new(spec.system_mut());
  token.send(&journal, Token);
  receiver.expect_no_message(dilated(Duration::from_millis(100)));
  token.expect_no_message(dilated(Duration::from_millis(100)));

  receiver.send(&journal, ReplayControl::BatchAck { replay_id: first_batch });
  token.expect_msg_type::<TokenConsumed>();
  let second_batch = expect_batch(&spec, &mut receiver, ["a-3", "a-4"]);

  receiver.send(&journal, ReplayControl::BatchAck { replay_id: second_batch });
  step(&mut spec, &journal);
  assert_eq!(text_of(&next_response(&spec, &mut receiver, 17)), "a-5");
  assert_eq!(text_of(&next_response(&spec, &mut receiver, 17)), "success 5");
}

/// Waits until the journal has handled what it got before.
fn expect_identity(spec: &mut FraktorSpec, journal: &ActorRef) {
  journal.tell(Identify::new("identify"), spec.test_actor());
  assert_eq!(spec.expect_msg_type::<ActorIdentity>().actor_ref(), Some(journal));
}

// A PersistentActor recovery should: discard an unpaired batching request when its requester
// terminates
#[test]
fn discard_an_unpaired_batching_request_when_its_requester_terminates() {
  let (mut spec, journal) = spec_with(PluginSettings::new(|_, _| Ok(SteppingJournal::props())));
  let persistence_id = "terminated-batching-requester";
  persist(&mut spec, &journal, persistence_id, 1);

  let requester = TestProbe::new(spec.system_mut()).ref_handle();
  journal.tell(ReplayControl::WithBatching { actor_instance_id: 23 }, requester.clone());
  expect_identity(&mut spec, &journal);
  spec.test_kit_mut().watch(&requester);
  requester.tell(PoisonPill, requester.no_sender());
  spec.test_kit_mut().expect_msg_terminated(dilated(Duration::from_secs(3)));
  expect_identity(&mut spec, &journal);

  let mut published = TestProbe::new(spec.system_mut());
  let requests = EventClass::of::<ReplayMessages>();
  assert!(spec.system().event_stream().subscribe(Some(published.ref_handle()), requests));
  journal.tell(replay_all(persistence_id, requester.clone()), requester);
  published.expect_no_message(dilated(Duration::from_millis(100)));
  // Without batches, the second step is the whole replay.
  step(&mut spec, &journal);
  step(&mut spec, &journal);
  assert_eq!(published.expect_msg_type::<ReplayMessages>().persistence_id, persistence_id);
}

struct Crash;

// A PersistentActor recovery should: ignore a replay completion from an earlier journal actor
// incarnation
#[test]
fn ignore_a_replay_completion_from_an_earlier_journal_actor_incarnation() {
  // The read of the highest sequence number waits for the gate of its incarnation.
  let gates = [WakeGate::new(), WakeGate::new()];
  let (reads, incarnation) = (gates.clone(), Arc::new(AtomicUsize::new(0)));
  let (mut spec, journal) = spec_with(PluginSettings::new(move |_, _| {
    let (reads, incarnation) = (reads.clone(), Arc::clone(&incarnation));
    let create = move || {
      let journal = InMemoryJournal::new();
      journal.arm_gate(reads[incarnation.fetch_add(1, Ordering::Relaxed)].clone());
      journal
    };
    Ok(AsyncWriteJournal::props_with_plugin_internal(create, |_, _, message| {
      if message.is::<Crash>() {
        return Err(IllegalStateError::new("restart the test journal".into()).into());
      }
      Ok(Some(message))
    }))
  }));

  let first_requester = TestProbe::new(spec.system_mut());
  first_requester.send(&journal, ReplayControl::WithBatching { actor_instance_id: 31 });
  first_requester.send(&journal, replay_all("old-journal-incarnation", first_requester.ref_handle()));
  journal.tell(Crash, spec.test_actor());

  let mut second_requester = TestProbe::new(spec.system_mut());
  second_requester.send(&journal, ReplayControl::WithBatching { actor_instance_id: 32 });
  second_requester.send(&journal, replay_all("new-journal-incarnation", second_requester.ref_handle()));
  expect_identity(&mut spec, &journal);

  gates[0].release();
  second_requester.expect_no_message(dilated(Duration::from_millis(100)));

  gates[1].release();
  assert_eq!(text_of(&next_response(&spec, &mut second_requester, 32)), "success 0");
}
