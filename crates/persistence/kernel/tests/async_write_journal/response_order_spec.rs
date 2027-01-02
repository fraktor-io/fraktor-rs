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
//! `persistence/src/test/scala/org/apache/pekko/persistence/journal/AsyncWriteJournalResponseOrderSpec.scala`.
//!
//! All three cases are ported here, with one more for the order of the responses.

use std::{collections::BTreeSet, ops::RangeInclusive, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup},
  pattern::circuit_breaker::config::CircuitBreakerSettings,
  routing::TimeoutError,
};
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{
    protocol::{WriteMessages, WriteResponse},
    AsyncWriteJournal, JournalSettings,
  },
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit_extension::TestTimeFactor};

use crate::controlled_journal::{write_of, ControlledJournal};

const WITH_GLOBAL_ORDER: &str = "pekko.persistence.journal.controlled-write-completion-plugin.with-global-order";
const NO_GLOBAL_ORDER: &str = "pekko.persistence.journal.controlled-write-completion-plugin.no-global-order";
const BYPASS_CALL_TIMEOUT: &str = "pekko.persistence.journal.controlled-write-completion-plugin.bypass-call-timeout";

struct CompleteWriteOps(Vec<u32>);

fn plugin(settings: JournalSettings) -> PluginSettings {
  PluginSettings::new(|_, _| {
    Ok(AsyncWriteJournal::props_with_plugin_internal(ControlledJournal::new, |journal, _, message| {
      let Some(CompleteWriteOps(ids)) = message.downcast_ref() else {
        return Ok(Some(message));
      };
      for id in ids {
        journal.end_write(&id.to_string(), Ok(Vec::new()));
      }
      Ok(None)
    }))
  })
  .with_journal(settings)
}

struct Spec {
  spec: FraktorSpec,
  journal: ActorRef,
}

impl Spec {
  fn new(journal_plugin_id: &str) -> Self {
    let call_timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(500));
    let breaker = CircuitBreakerSettings::new(10, call_timeout, Duration::from_secs(30));
    let setup = PersistenceSetup::new()
      .with_plugin(WITH_GLOBAL_ORDER, plugin(JournalSettings::new().with_write_response_global_order(true)))
      .with_plugin(NO_GLOBAL_ORDER, plugin(JournalSettings::new().with_write_response_global_order(false)))
      .with_plugin(BYPASS_CALL_TIMEOUT, plugin(JournalSettings::new().with_circuit_breaker(breaker)));
    let spec =
      FraktorSpec::with_setup("AsyncWriteJournalResponseOrderSpec", ActorSystemSetup::empty().with_setup(setup));
    let persistence = Persistence::get(&spec.system().downgrade()).expect("the extension");
    let journal = persistence.journal_for(journal_plugin_id).expect("the journal");
    Self { spec, journal }
  }

  fn write(&self, persistence_id: u32, bypass_circuit_breaker: bool) {
    let messages = vec![write_of(&persistence_id.to_string(), 0, String::new())];
    let write =
      WriteMessages::new(messages, self.spec.test_actor(), 1).with_bypass_circuit_breaker(bypass_circuit_breaker);
    self.journal.tell(write, self.spec.test_actor());
  }

  fn write_all(&self, persistence_ids: RangeInclusive<u32>) {
    persistence_ids.for_each(|id| self.write(id, false));
  }

  fn complete(&self, persistence_ids_in_order: impl IntoIterator<Item = u32>) {
    self.journal.tell(CompleteWriteOps(persistence_ids_in_order.into_iter().collect()), self.spec.test_actor());
  }

  /// Receives `n` responses and returns the persistence ids of the written events.
  fn receive_ids(&mut self, n: usize) -> Vec<u32> {
    let responses = self.spec.test_kit_mut().receive_n(n, Duration::from_secs(3));
    let written = responses.iter().filter_map(|response| match response.downcast_ref() {
      | Some(WriteResponse::WriteMessageSuccess { persistent, .. }) => Some(&persistent.persistence_id),
      | _ => None,
    });
    written.map(|id| id.parse().expect("the number of a persistence id")).collect()
  }
}

// AsyncWriteJournal must: return write responses in request order if global response order is enabled
#[test]
fn write_responses_come_in_request_order_if_global_response_order_is_enabled() {
  let mut spec = Spec::new(WITH_GLOBAL_ORDER);
  spec.write_all(1..=9);
  spec.complete((2..=9).rev());
  let max = spec.spec.test_kit_settings().expect_no_message_default_timeout();
  spec.spec.test_kit_mut().expect_no_message(max);
  spec.complete([1]);
  assert_eq!(spec.receive_ids(18), (1..=9).collect::<Vec<_>>());
}

/// The same for other orders of completion, which Pekko does not test.
#[test]
fn write_responses_come_in_request_order_whichever_write_ends_first() {
  for first in 1..=5 {
    let mut spec = Spec::new(WITH_GLOBAL_ORDER);
    spec.write_all(1..=5);
    spec.complete((first..=5).chain((1..first).rev()));
    assert_eq!(spec.receive_ids(10), [1, 2, 3, 4, 5], "write {first} ends first");
  }
}

// AsyncWriteJournal must: return write responses as soon as the operation is complete if global
// response order is disabled
#[test]
fn write_responses_come_as_soon_as_the_operation_is_complete_if_global_response_order_is_disabled() {
  let mut spec = Spec::new(NO_GLOBAL_ORDER);
  spec.write_all(1..=9);
  spec.complete((2..=9).rev());
  assert_eq!(spec.receive_ids(16).into_iter().collect::<BTreeSet<_>>(), (2..=9).collect());
  spec.complete([1]);
  assert_eq!(spec.receive_ids(2), [1]);
}

// AsyncWriteJournal with writes bypassing the circuit breaker must: time out a bypassed write that
// never completes and release the responses of later writes
#[test]
fn a_bypassed_write_that_never_completes_times_out_and_releases_the_responses_of_later_writes() {
  let mut spec = Spec::new(BYPASS_CALL_TIMEOUT);
  spec.write(1, true);
  spec.write(2, false);
  spec.complete([2]);

  let failed = spec.spec.expect_msg_type::<WriteResponse>();
  assert!(matches!(failed, WriteResponse::WriteMessagesFailed { .. }));
  let WriteResponse::WriteMessageFailure { message, cause, .. } = spec.spec.expect_msg_type() else {
    panic!("the bypassed write fails");
  };
  assert_eq!(message.persistence_id.as_ref(), "1");
  assert!(cause.is::<TimeoutError>(), "{cause}");
  assert!(matches!(spec.spec.expect_msg_type(), WriteResponse::WriteMessagesSuccessful));
  assert_eq!(spec.receive_ids(1), [2]);
  // Release storage only after the later reply passed the timed-out write.
  spec.complete([1]);
}
