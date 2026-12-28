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

//! Replay of `persistence_replay_budget_contract.qnt` over `ReplayPager` and `ReplayFilter` (#2424, #2570).

use fraktor_persistence_kernel::{
  lifecycle::PersistenceCommand,
  replay::{ReplayFailure, ReplayFilter, ReplayFilterMode, ReplayPager},
};
use fraktor_persistence_kernel_domain::journal::ReplayFilterBounds;
use fraktor_persistence_port::journal::{JournalError, JournalRecord};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_replay_budget_contract.qnt";
const LIVE: u64 = 3;
const BATCH: u64 = 2;
const SESSION: u64 = 1;
const REPLAY: u64 = 1;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  next_read: i64,
  remaining: u64,
  status: String,
  recovered: Vec<u64>,
}

struct Replaying {
  pager: ReplayPager,
  filter: ReplayFilter,
  events: Vec<JournalRecord>,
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
    manifest: Default::default(),
    adapter_manifest: Default::default(),
    writer_uuid: "writer".into(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

impl Recovering {
  fn start(&mut self, deleted: u64, limit: u64) {
    let highest = deleted + LIVE;
    let pager = ReplayPager::new("p-1".into(), SESSION, REPLAY, 1, highest, limit, BATCH);
    let window = ReplayFilterBounds::DEFAULT.window_size() as usize;
    let filter = ReplayFilter::new(ReplayFilterMode::RepairByDiscardOld, window, 10).expect("positive bounds");
    self.observed = Observation::default();
    self.replaying = Some(Replaying { pager, filter, events: (deleted + 1..=highest).map(event).collect() });
    self.observe();
  }

  fn read_batch(&mut self, fails: bool) {
    let Replaying { pager, filter, events } = self.replaying.as_mut().expect("a replay");
    let Some(PersistenceCommand::ReplayPage { session_id, batch_id, from_sequence_nr, to_sequence_nr, max, .. }) =
      pager.next_read()
    else {
      panic!("expected the request of a batch");
    };
    let in_batch = events.iter().filter(|event| (from_sequence_nr..=to_sequence_nr).contains(&event.sequence_nr));
    let batch: Vec<_> = in_batch.take(max as usize).cloned().collect();
    let result = if fails {
      Err(ReplayFailure { prefix: batch, cause: JournalError::IoFailure("disk".into()) })
    } else {
      Ok(batch)
    };
    let accepted = pager.accept_page(session_id, batch_id, result).expect("the requested batch");
    let failed = accepted.is_err();
    for record in accepted.unwrap_or_else(|failure| failure.prefix) {
      let released = filter.push(record).expect("one writer in order");
      self.observed.recovered.extend(released.iter().map(|record| record.sequence_nr));
    }
    if pager.is_closed() {
      self.observed.recovered.extend(filter.flush().iter().map(|record| record.sequence_nr));
    } else {
      assert!(pager.ack_batch(session_id, batch_id), "an open replay waits for the acknowledgement");
    }
    self.observe();
    if failed {
      self.observed.status = "failed".into();
    }
  }

  fn delete_between_batches(&mut self, to: u64) {
    let replaying = self.replaying.as_mut().expect("a replay");
    replaying.events.retain(|event| event.sequence_nr > to);
    self.observe();
  }

  /// Reads the next request, the rest of the limit, and the end of the replay from the pager.
  fn observe(&mut self) {
    let pager = &self.replaying.as_ref().expect("a replay").pager;
    (self.observed.next_read, self.observed.remaining) = match pager.next_read() {
      | Some(PersistenceCommand::ReplayPage { from_sequence_nr, max, .. }) => (from_sequence_nr as i64, max),
      | _ => (-1, 0),
    };
    self.observed.status = if pager.is_closed() { "completed" } else { "replaying" }.into();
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
