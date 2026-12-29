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

//! Replays the contract of a query for a tag on the in-memory journal of the testkit and its read side (#952).

use std::time::Duration;

use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, WriteResult},
  read_journal::{QueryPage, ReadJournalEnvelope, ReadJournalOffset, ReadJournalPort},
};
use fraktor_persistence_tck::drive_port_future;
use fraktor_persistence_testkit::{
  dilated,
  fault::JournalFault,
  memory::{InMemoryJournal, InMemoryReadJournal},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{run_mbt, Walks};

const SPEC: &str = "../../persistence-testkit/bundle/specs/interface/event_storage_tag_query_contract.qnt";
const TAG: &str = "red";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  wrote_a: u64,
  event_a1: u64,
  event_a2: u64,
  event_b: u64,
  highest: u64,
  cursor: u64,
  got_a1: bool,
  got_a2: bool,
  got_b: bool,
}

/// A journal with one reader, which takes one event at a time.
struct Scene {
  journal: InMemoryJournal,
  reader: InMemoryReadJournal,
  cursor: u64,
  got: Vec<(String, u64)>,
}

fn position(offset: &ReadJournalOffset) -> u64 {
  offset.position().expect("a sequence offset")
}

impl Scene {
  fn new() -> Self {
    let journal = InMemoryJournal::new();
    let reader = InMemoryReadJournal::new(&journal);
    Self { journal, reader, cursor: 0, got: Vec::new() }
  }

  fn limit() -> Duration {
    dilated(Duration::from_secs(5))
  }

  /// The highest sequence number of `pid`, which outlives its events.
  fn highest_of(&self, pid: &str) -> u64 {
    let page = drive_port_future(self.reader.events_by_persistence_id(pid, 1, u64::MAX, 0), Self::limit());
    page.expect("the memory answers").expect("a page").highest
  }

  fn write(&self, pid: &str, count: u64, tag: &str) -> WriteResult {
    let first = self.highest_of(pid) + 1;
    let record = |sequence_nr| JournalRecord {
      persistence_id: pid.into(),
      sequence_nr,
      payload: Vec::new(),
      serializer_id: 0,
      manifest: "".into(),
      adapter_manifest: "".into(),
      writer_uuid: "writer".into(),
      timestamp_millis: 0,
      tags: vec![tag.into()],
      deleted: false,
    };
    let batch = JournalWriteBatch::new(pid.into(), (first..first + count).map(record).collect()).expect("a batch");
    drive_port_future(self.journal.write_messages(vec![batch]), Self::limit()).expect("the memory answers")
  }

  fn store(&self, pid: &str, count: u64, tag: &str) {
    assert_eq!(self.write(pid, count, tag), Ok(vec![Ok(())]));
  }

  fn delete_first(&self) {
    let deleted = drive_port_future(self.journal.delete_messages_to("a", 1), Self::limit());
    assert_eq!(deleted, Some(Ok(())));
  }

  fn page(&self, after: u64, limit: usize) -> QueryPage<ReadJournalEnvelope, ReadJournalOffset> {
    let after = ReadJournalOffset::from_position(after);
    let page = drive_port_future(self.reader.events_by_tag(TAG, &after, None, limit), Self::limit());
    page.expect("the memory answers").expect("a page")
  }

  fn follow(&mut self) {
    for row in self.page(self.cursor, 1).rows {
      self.cursor = position(&row.offset);
      self.got.push((row.persistence_id, row.sequence_nr));
    }
  }
}

impl ReplayDriver for Scene {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  /// A mutant changes what the model expects. The journal gets the input of the rule that the mutant breaks.
  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "init" => *self = Self::new(),
      | "writeA" => self.store("a", 1, TAG),
      | "writeBatchA" => self.store("a", 2, TAG),
      | "writeB" => self.store("b", 1, TAG),
      | "writeOther" => self.store("c", 1, "blue"),
      | "rejectWrite" | "mutantRejectStores" => {
        self.journal.inject_fault(JournalFault::RejectBatch { batch_index: 0, reason: "refused".into() });
        assert_eq!(self.write("b", 1, TAG), Ok(vec![Err(JournalError::Rejected("refused".into()))]));
      },
      | "failWrite" => {
        let failure = JournalError::IoFailure("disk".into());
        self.journal.inject_fault(JournalFault::WriteFail(failure.clone()));
        assert_eq!(self.write("a", 1, TAG), Err(failure));
      },
      | "deleteFirstA" | "mutantDeleteReuses" => self.delete_first(),
      | "follow" | "mutantFollowSkips" => self.follow(),
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observed> {
    let page = self.page(0, usize::MAX);
    let at = |pid: &str, sequence_nr| {
      let row = page.rows.iter().find(|row| row.persistence_id == pid && row.sequence_nr == sequence_nr);
      row.map_or(0, |row| position(&row.offset))
    };
    let got = |pid: &str, sequence_nr| self.got.iter().any(|(name, number)| name == pid && *number == sequence_nr);
    Ok(Observed {
      wrote_a: self.highest_of("a"),
      event_a1: at("a", 1),
      event_a2: at("a", 2),
      event_b: at("b", 1),
      highest: position(&page.highest),
      cursor: self.cursor,
      got_a1: got("a", 1),
      got_a2: got("a", 2),
      got_b: got("b", 1),
    })
  }
}

impl Driver for Scene {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Scene> for Observed {
  fn from_driver(driver: &Scene) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn follow(step: &str) -> Result<usize, String> {
  run_mbt(SPEC, &Walks { step, count: 30, steps: 15 }, Scene::new())
}

#[test]
#[ignore = "requires the cached Quint trace or the Quint executable"]
fn the_in_memory_journal_keeps_the_order_of_its_writes() {
  let states = follow("step").unwrap_or_else(|divergence| panic!("{divergence}"));
  let expected = if ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE") == ReplayMode::Live { 480 } else { 300 };
  assert!(states >= expected, "replayed only {states} states");
}

#[test]
#[ignore = "requires the cached Quint trace or the Quint executable"]
fn the_in_memory_journal_leaves_each_broken_contract_where_it_differs() {
  for (broken, difference) in [
    ("mutantRejectStep", "mutantRejectStores.eventB: "),
    ("mutantDeleteStep", "writeA.eventA2: "),
    ("mutantFollowStep", "mutantFollowSkips.cursor: "),
  ] {
    let divergence = follow(broken).expect_err(broken);
    assert!(divergence.contains(difference), "{broken}: {divergence}");
  }
}
