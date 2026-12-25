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

//! Replays the batches in which a journal actor replays events (#2587).

use std::collections::BTreeMap;

use fraktor_persistence_kernel::{
  journal::{
    protocol::{ReplayBatchResponse, ReplayControl, ReplayMessages, ReplayResponse, WriteMessages},
    JournalSettings, ReplayFilterSettings,
  },
  replay::ReplayFilterMode,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use super::{
  held_journal::HeldJournal,
  journal_world::{write_of, Crash, JournalWorld},
};
use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_journal_replays_contract.qnt";
/// `LAST_EVENT` and `BATCH_SIZE` of the model.
const LAST_EVENT: u64 = 3;
const BATCH_SIZE: u64 = 2;
const PERSISTENCE_ID: &str = "p";

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Heard {
  number: u64,
  what: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Replayed {
  calls: Vec<u64>,
  heard: Vec<Heard>,
}

/// A journal actor with three events.
#[derive(Default)]
struct Replays {
  world: Option<JournalWorld>,
  started: i32,
  /// The number under which the journal runs each replay that has waited.
  numbers: BTreeMap<i32, u64>,
  replayed: Replayed,
}

impl Replays {
  fn new() -> Self {
    let filter = ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off);
    let settings = JournalSettings::new().with_replay_batch_size(BATCH_SIZE).with_replay_filter(filter);
    let mut world = JournalWorld::new(HeldJournal::holding_replays(), settings);
    let events = (1..=LAST_EVENT).map(|number| write_of(PERSISTENCE_ID, number)).collect();
    world.tell(WriteMessages::new(events, world.listener(), 1));
    assert_eq!(world.settle().len(), 4, "the request and its events are answered");
    Self { world: Some(world), ..Self::default() }
  }

  fn world(&mut self) -> &mut JournalWorld {
    self.world.as_mut().expect("a run begins with Init")
  }

  /// Each replay belongs to an incarnation of its own, so that its responses tell it.
  fn start(&mut self) {
    self.started += 1;
    let actor_instance_id = self.started;
    let world = self.world();
    world.tell(ReplayControl::WithBatching { actor_instance_id });
    world.tell(ReplayMessages {
      from_sequence_nr: 1,
      to_sequence_nr: u64::MAX,
      max: u64::MAX,
      persistence_id: PERSISTENCE_ID.into(),
      persistent_actor: world.listener(),
    });
  }

  fn acknowledge(&mut self, replay: i32) {
    let replay_id = self.numbers[&replay];
    self.world().tell(ReplayControl::BatchAck { replay_id });
  }

  fn settle(&mut self) {
    let messages = self.world().settle();
    self.replayed.calls = self.world().held.calls();
    for message in messages {
      let ReplayBatchResponse { actor_instance_id, response } = message.downcast_ref().expect("a response");
      let (what, number) = match response {
        | ReplayResponse::ReplayedMessage(event) => ("event", event.sequence_nr),
        | ReplayResponse::ReplayBatchReady { replay_id } => {
          self.numbers.insert(*actor_instance_id, *replay_id);
          ("ready", 0)
        },
        | ReplayResponse::RecoverySuccess { highest_sequence_nr } => {
          assert_eq!(*highest_sequence_nr, LAST_EVENT);
          ("success", 0)
        },
        | ReplayResponse::ReplayMessagesFailure { .. } => ("failure", 0),
      };
      self.replayed.heard.push(Heard { number, what: what.into() });
    }
  }
}

impl ReplayDriver for Replays {
  type State = Replayed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => *self = Self::new(),
      | "Start" => self.start(),
      | "EndCall" => self.world().held.end(pick(step, "call"), pick(step, "succeeds")),
      | "Acknowledge" => self.acknowledge(pick(step, "replay")),
      | "Cancel" => self.world().tell(ReplayControl::Cancel),
      | "Crash" => self.world().tell(Crash),
      | other => panic!("unknown action {other}"),
    }
    self.settle();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.replayed.clone())
  }
}

impl Driver for Replays {
  type State = Replayed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Replays> for Replayed {
  fn from_driver(driver: &Replays) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_journal_replays_in_batches_as_the_model_says() {
  let runs = [
    ("batchesWaitForTheirAcknowledgementTest", 6),
    ("repeatedAcknowledgementIsStaleTest", 6),
    ("oldAcknowledgementIsStaleTest", 9),
    ("callOfAnEarlierJournalIsIgnoredTest", 6),
    ("cancelledReplayIsSilentTest", 5),
    ("failedCallEndsTheReplayTest", 6),
  ];
  replay_mbt(SPEC, &runs, Replays::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn batched_replays_leave_each_broken_model_where_it_differs() {
  let mutants = [
    Mutant {
      name: "BugOldAcknowledgementCounts",
      run: "oldAcknowledgementIsStaleTest",
      edits: &[("val counts = replay == journal.session.replay and ", "val counts = ")],
      violates: ("batchesAreAcknowledged", "acknowledge"),
      diverges: "oldAcknowledgementIsStaleTest step 7 Acknowledge.calls: expected [0,1,0,1,3], got [0,1,0,1]",
    },
    Mutant {
      name: "BugSecondAcknowledgementCounts",
      run: "repeatedAcknowledgementIsStaleTest",
      edits: &[(
        "val counts = replay == journal.session.replay and journal.session.phase == \"waiting\"",
        "val counts = replay == journal.session.replay",
      )],
      violates: ("oneCallAtATime", "acknowledge"),
      diverges: "repeatedAcknowledgementIsStaleTest step 5 Acknowledge.calls: expected [0,1,3,3], got [0,1,3]",
    },
    Mutant {
      name: "BugNumbersBeginAgain",
      run: "callOfAnEarlierJournalIsIgnoredTest",
      edits: &[(
        "lastAction' = Crash,\n    become({ ...journal, ",
        "lastAction' = Crash,\n    become({ ...journal, lastReplay: 0, ",
      )],
      violates: ("oneCallAtATime", "start"),
      diverges: "callOfAnEarlierJournalIsIgnoredTest step 4 EndCall.calls: expected [0,0,1], got [0,0]",
    },
    Mutant {
      name: "BugBatchBeginsWithTheLastEvent",
      run: "batchesWaitForTheirAcknowledgementTest",
      edits: &[("next: batchEnd + 1", "next: batchEnd")],
      violates: ("eachEventOnceAndInOrder", "endCall"),
      diverges: "batchesWaitForTheirAcknowledgementTest step 4 Acknowledge.calls: expected [0,1,2], got [0,1,3]",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Replays::default);
}
