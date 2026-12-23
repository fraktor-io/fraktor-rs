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

//! Replay of `persistence_replay_budget.qnt` over the recovery of `PersistentActor` (#2424).

use fraktor_persistence_domain::event_sourcing::{Recovery, SnapshotSelectionCriteria};
use fraktor_persistence_kernel::lifecycle::{
  PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor,
};
use fraktor_persistence_port::journal::{JournalError, JournalRecord, ReplayFailure, WriterUuid};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/persistence_replay_budget.qnt";
const LIVE: u64 = 3;
const PAGE: u64 = 2;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  next_read: i64,
  status: String,
  recovered: Vec<u64>,
}

struct Replaying {
  actor: PersistentActor<String>,
  rows: Vec<JournalRecord>,
  batch_id: u64,
}

#[derive(Default)]
struct Recovering {
  replaying: Option<Replaying>,
  observed: Observation,
}

fn row(sequence_nr: u64, deleted: bool) -> JournalRecord {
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
    deleted,
  }
}

/// The batch and the offset of the only command, which must ask for a whole page.
fn next_read(commands: &[PersistenceCommand]) -> (u64, u64) {
  let [PersistenceCommand::ReplayPage { batch_id, raw_offset, max: PAGE, .. }] = commands else {
    panic!("expected one read of {PAGE} rows, got {commands:?}");
  };
  (*batch_id, *raw_offset)
}

impl Recovering {
  fn start(&mut self, deleted: u64, limit: u64) {
    let mut config = PersistenceConfig::new("p-1".into());
    config.replay_page_size = PAGE;
    config.recovery =
      Recovery::Custom { from_snapshot: SnapshotSelectionCriteria::NONE, to_sequence_nr: u64::MAX, replay_max: limit };
    let mut actor = PersistentActor::new(config, WriterUuid::new("writer").expect("not empty"));
    actor.start();
    let session = actor.session_id();
    let highest = deleted + LIVE;
    let (outcomes, commands) = actor.on_highest_sequence_nr(session, Ok(highest));
    if limit == 0 {
      assert!(commands.is_empty(), "{commands:?}");
      self.observed = Observation { next_read: -1, ..Observation::default() };
      self.observe(outcomes);
      return;
    }
    assert!(outcomes.is_empty(), "{outcomes:?}");
    let (batch_id, offset) = next_read(&commands);
    self.observed = Observation { next_read: offset as i64, status: "replaying".into(), recovered: Vec::new() };
    let rows = (1..=highest).map(|seq| row(seq, seq <= deleted)).collect();
    self.replaying = Some(Replaying { actor, rows, batch_id });
  }

  fn read_page(&mut self, fails: bool) {
    let Replaying { actor, rows, batch_id } = self.replaying.as_mut().expect("a started recovery");
    let page: Vec<_> = rows.iter().skip(self.observed.next_read as usize).take(PAGE as usize).cloned().collect();
    let result =
      if fails { Err(ReplayFailure { prefix: page, cause: JournalError::IoFailure("disk".into()) }) } else { Ok(page) };
    let session = actor.session_id();
    let (outcomes, _) = actor.on_replay_page(session, *batch_id, result);
    let next = actor.ack_replay_batch(session, *batch_id);
    self.observed.next_read = next.map_or(-1, |command| next_read(&[command]).1 as i64);
    self.observe(outcomes);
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

impl Driver for Recovering {
  type State = Observation;

  fn config() -> Config {
    Config { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    match step.action_taken.as_str() {
      | "Start" => self.start(pick(step, "deleted"), pick(step, "limit")),
      | "ReadPage" => self.read_page(pick(step, "fails")),
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }
}

impl State<Recovering> for Observation {
  fn from_driver(driver: &Recovering) -> QuintResult<Self> {
    Ok(driver.observed.clone())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recovery_replays_all_runs() {
  let runs: [(&str, usize); 5] = [
    ("limitOfZeroTest", 1),
    ("deletedRowsDoNotCountTest", 4),
    ("limitAboveTheLiveEventsTest", 4),
    ("failureAfterTheLimitTest", 2),
    ("failureBeforeTheLimitTest", 2),
  ];
  replay_mbt(SPEC, &runs, Recovering::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recovery_rejects_broken_traces() {
  let mutants: [Mutant<'_>; 3] = [
    Mutant {
      name: "BugCountsDeletedRows",
      run: "partlyDeletedPageStepTest",
      edits: &[("val counted = taken", "val counted = rows")],
      violates: ("limitCountsLiveEvents", "readPage"),
      diverges: "partlyDeletedPageStepTest step 1 ReadPage.nextRead: expected -1, got 2",
    },
    Mutant {
      name: "BugStopsAtPageWithoutEvents",
      run: "deletedPageStepTest",
      edits: &[("val ended = rows == 0", "val ended = taken == 0")],
      violates: ("limitCountsLiveEvents", "readPage"),
      diverges: "deletedPageStepTest step 1 ReadPage.nextRead: expected -1, got 2",
    },
    Mutant {
      name: "BugFailsAfterTheLimit",
      run: "failureAfterTheLimitTest",
      edits: &[("val failed = fails and not(reached)", "val failed = fails")],
      violates: ("failureAfterLimitIsIgnored", "readPage"),
      diverges: r#"failureAfterTheLimitTest step 1 ReadPage.status: expected "failed", got "completed""#,
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Recovering::default);
}

#[test]
fn every_observed_field_is_compared() {
  let observed = serde_json::to_value(Observation::default()).expect("a state");
  assert_eq!(observed.as_object().expect("named fields").len(), 3);
}
