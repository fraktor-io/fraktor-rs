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

//! Replay of `persistence_replay_budget_contract.qnt` over the recovery of `PersistentActor` (#2424, #2570).

use fraktor_persistence_domain::event_sourcing::{Recovery, SnapshotSelectionCriteria};
use fraktor_persistence_kernel::lifecycle::{
  PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor,
};
use fraktor_persistence_kernel::replay::ReplayFailure;
use fraktor_persistence_port::journal::{JournalError, JournalRecord, WriterUuid};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_replay_budget_contract.qnt";
const LIVE: u64 = 3;
const BATCH: u64 = 2;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  next_read: i64,
  remaining: u64,
  status: String,
  recovered: Vec<u64>,
}

struct Replaying {
  actor: PersistentActor<String>,
  events: Vec<JournalRecord>,
  requested: PersistenceCommand,
}

#[derive(Default)]
struct Recovering {
  replaying: Option<Replaying>,
  observed: Observation,
}

fn event(sequence_nr: u64) -> JournalRecord {
  JournalRecord {
    persistence_id: "p-1".into(),
    sequence_nr,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: String::new(),
    adapter_manifest: String::new(),
    writer_uuid: "writer".into(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

impl Recovering {
  fn start(&mut self, deleted: u64, limit: u64) {
    let mut config = PersistenceConfig::new("p-1".into());
    config.replay_page_size = BATCH;
    config.recovery =
      Recovery::Custom { from_snapshot: SnapshotSelectionCriteria::NONE, to_sequence_nr: u64::MAX, replay_max: limit };
    let mut actor = PersistentActor::new(config, WriterUuid::new("writer").expect("not empty"));
    actor.start();
    let session = actor.session_id();
    let highest = deleted + LIVE;
    let (outcomes, mut commands) = actor.on_highest_sequence_nr(session, Ok(highest));
    self.observed = Observation { status: "replaying".into(), ..Observation::default() };
    self.observe(outcomes);
    let requested = commands.pop();
    assert!(commands.is_empty(), "{commands:?}");
    self.request(actor, (deleted + 1..=highest).map(event).collect(), requested);
  }

  fn read_batch(&mut self, fails: bool) {
    let Replaying { mut actor, events, requested } = self.replaying.take().expect("a requested batch");
    let PersistenceCommand::ReplayPage { batch_id, from_sequence_nr, to_sequence_nr, max, .. } = requested else {
      panic!("expected the request of a batch, got {requested:?}");
    };
    let in_batch = events.iter().filter(|event| (from_sequence_nr..=to_sequence_nr).contains(&event.sequence_nr));
    let batch: Vec<_> = in_batch.take(max as usize).cloned().collect();
    let result = if fails {
      Err(ReplayFailure { prefix: batch, cause: JournalError::IoFailure("disk".into()) })
    } else {
      Ok(batch)
    };
    let session = actor.session_id();
    let (outcomes, _) = actor.on_replay_page(session, batch_id, result);
    let next = actor.ack_replay_batch(session, batch_id);
    self.observe(outcomes);
    self.request(actor, events, next);
  }

  fn delete_between_batches(&mut self, to: u64) {
    let replaying = self.replaying.as_mut().expect("a replaying actor");
    replaying.events.retain(|event| event.sequence_nr > to);
  }

  /// Keeps the request for the next batch, if there is one.
  fn request(&mut self, actor: PersistentActor<String>, events: Vec<JournalRecord>, next: Option<PersistenceCommand>) {
    (self.observed.next_read, self.observed.remaining) = match &next {
      | Some(PersistenceCommand::ReplayPage { from_sequence_nr, max, .. }) => (*from_sequence_nr as i64, *max),
      | _ => (-1, 0),
    };
    self.replaying = next.map(|requested| Replaying { actor, events, requested });
  }

  fn observe(&mut self, outcomes: Vec<PersistenceOutcome<String>>) {
    for outcome in outcomes {
      match outcome {
        | PersistenceOutcome::RecoveredEvent(record) => self.observed.recovered.push(record.sequence_nr),
        | PersistenceOutcome::RecoveryCompleted { .. } => self.observed.status = "completed".into(),
        | PersistenceOutcome::RecoveryFailed(_) => self.observed.status = "failed".into(),
        | other => panic!("unexpected outcome {other:?}"),
      }
    }
  }
}

impl ReplayDriver for Recovering {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Start" => self.start(pick(step, "deleted"), pick(step, "limit")),
      | "ReadBatch" => self.read_batch(pick(step, "fails")),
      | "Delete" => self.delete_between_batches(pick(step, "toSeq")),
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.observed.clone())
  }
}

impl Driver for Recovering {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Recovering> for Observation {
  fn from_driver(driver: &Recovering) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recovery_replays_all_runs() {
  let runs: [(&str, usize); 6] = [
    ("limitOfZeroTest", 1),
    ("deletedEventsDoNotCountTest", 4),
    ("limitAboveTheLiveEventsTest", 3),
    ("failureAtTheLimitTest", 2),
    ("failureBeforeTheLimitTest", 2),
    ("deleteBetweenBatchesTest", 4),
  ];
  replay_mbt(SPEC, &runs, Recovering::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recovery_rejects_broken_traces() {
  let mutants: [Mutant<'_>; 6] = [
    Mutant {
      name: "BugCountsDeletedEvents",
      run: "partlyDeletedBatchStepTest",
      edits: &[("val counted = taken", "val counted = end - nextRead + 1")],
      violates: ("limitCountsLiveEvents", "readBatch"),
      diverges: "partlyDeletedBatchStepTest step 1 ReadBatch.nextRead: expected -1, got 3",
    },
    Mutant {
      name: "BugStopsAtBatchWithoutEvents",
      run: "deletedBatchStepTest",
      edits: &[("val ended = end == highest", "val ended = end == highest or taken == 0")],
      violates: ("limitCountsLiveEvents", "readBatch"),
      diverges: "deletedBatchStepTest step 1 ReadBatch.nextRead: expected -1, got 3",
    },
    Mutant {
      name: "BugIgnoresFailureAtTheLimit",
      run: "failureAtTheLimitTest",
      edits: &[("val failed = fails", "val failed = fails and not(reached)")],
      violates: ("failureFailsTheRecovery", "readBatch"),
      diverges: r#"failureAtTheLimitTest step 1 ReadBatch.status: expected "completed", got "failed""#,
    },
    Mutant {
      name: "BugReadsTheEdgeTwice",
      run: "limitAboveTheLiveEventsTest",
      edits: &[("val following = end + 1", "val following = end")],
      violates: ("limitCountsLiveEvents", "readBatch"),
      diverges: "limitAboveTheLiveEventsTest step 1 ReadBatch.nextRead: expected 2, got 3",
    },
    Mutant {
      name: "BugSkipsTheEdge",
      run: "limitAboveTheLiveEventsTest",
      edits: &[("val following = end + 1", "val following = end + 2")],
      violates: ("limitCountsLiveEvents", "readBatch"),
      diverges: "limitAboveTheLiveEventsTest step 1 ReadBatch.nextRead: expected 4, got 3",
    },
    Mutant {
      name: "BugDeleteShiftsNextRead",
      run: "deleteBetweenBatchesTest",
      edits: &[(
        "replayed' = replayed,\n    nextRead' = nextRead,\n    prevNextRead' = nextRead,\n    status' = status,\n    recovered' = recovered,\n  }\n\n  action rest",
        "replayed' = replayed,\n    nextRead' = nextRead + 1,\n    prevNextRead' = nextRead,\n    status' = status,\n    recovered' = recovered,\n  }\n\n  action rest",
      )],
      violates: ("deleteKeepsCursor", "deleteDuringReplay"),
      diverges: "deleteBetweenBatchesTest step 2 Delete.nextRead: expected 4, got 3",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Recovering::default);
}

#[test]
fn every_observed_field_is_compared() {
  let observed = serde_json::to_value(Observation::default()).expect("a state");
  assert_eq!(observed.as_object().expect("named fields").len(), 4);
}
