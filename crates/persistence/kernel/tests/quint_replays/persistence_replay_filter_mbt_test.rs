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

//! Replays the writer and sequence-number checks of `ReplayFilter` (#2404).

use fraktor_persistence_kernel::replay::{ReplayFilter, ReplayFilterMode};
use fraktor_persistence_kernel_domain::journal::ReplayFilterConfigError;
use fraktor_persistence_port::journal::JournalRecord;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_replay_filter_contract.qnt";

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Row {
  seq: u64,
  writer: String,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Output {
  emitted: Vec<Row>,
  warnings: u64,
  failed: bool,
  config_error: String,
}

#[derive(Default)]
struct Filter {
  filter: Option<ReplayFilter>,
  emitted: Vec<Row>,
  config_error: String,
}

impl Filter {
  fn configured(&mut self) -> &mut ReplayFilter {
    self.filter.as_mut().expect("a configured filter")
  }

  fn emit(&mut self, records: Vec<JournalRecord>) {
    self.emitted.extend(records.into_iter().map(|r| Row { seq: r.sequence_nr, writer: r.writer_uuid.to_string() }));
  }
}

fn mode(name: &str) -> ReplayFilterMode {
  match name {
    | "repair" => ReplayFilterMode::RepairByDiscardOld,
    | "warn" => ReplayFilterMode::Warn,
    | "fail" => ReplayFilterMode::Fail,
    | other => panic!("unknown mode {other}"),
  }
}

fn record(seq: u64, writer: String) -> JournalRecord {
  JournalRecord {
    persistence_id: "p1".into(),
    sequence_nr: seq,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: Default::default(),
    adapter_manifest: Default::default(),
    writer_uuid: writer.into(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

impl ReplayDriver for Filter {
  type State = Output;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "Configure" => {
        let name: String = pick(step, "mode");
        match ReplayFilter::new(mode(&name), pick(step, "window"), pick(step, "maxOld")) {
          | Ok(filter) => {
            self.filter = Some(filter);
            self.config_error.clear();
          },
          | Err(ReplayFilterConfigError::ZeroWindowSize) => {
            self.filter = None;
            self.config_error = "windowSize".into();
          },
          | Err(ReplayFilterConfigError::ZeroMaxOldWriters) => {
            self.filter = None;
            self.config_error = "maxOldWriters".into();
          },
        }
      },
      | "Push" => {
        let pushed = self.configured().push(record(pick(step, "seq"), pick(step, "writer")));
        assert_eq!(pushed.is_err(), self.configured().is_failed(), "push reports a failure that the filter holds");
        self.emit(pushed.unwrap_or_default());
      },
      | "Flush" => {
        let flushed = self.configured().flush();
        self.emit(flushed);
      },
      | other => panic!("unknown stimulus {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let filter = self.filter.as_ref();
    Ok(Output {
      emitted: self.emitted.clone(),
      warnings: filter.map_or(0, ReplayFilter::warnings),
      failed: filter.is_some_and(ReplayFilter::is_failed),
      config_error: self.config_error.clone(),
    })
  }
}

impl Driver for Filter {
  type State = Output;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Filter> for Output {
  fn from_driver(driver: &Filter) -> Result<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn replay_filter_replays_all_runs() {
  let runs = [
    ("rejectZeroWindowTest", 2),
    ("rejectZeroMaxOldWritersTest", 2),
    ("unitBoundsWorkTest", 6),
    ("repairGoesBackTest", 8),
    ("warnGoesBackTest", 6),
    ("failGoesBackTest", 7),
    ("restartsKeepHistoryTest", 9),
    ("overlapRepairTest", 9),
    ("overlapWarnTest", 8),
    ("overlapFailTest", 5),
    ("overlapOutsideWindowTest", 6),
    ("forgottenWriterTest", 9),
  ];
  replay_mbt(SPEC, &runs, Filter::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn replay_filter_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugAcceptZeroWindow",
      run: "rejectZeroWindowTest",
      edits: &[("if (window <= 0) \"windowSize\"", "if (false) \"windowSize\"")],
      violates: ("zeroConfigRefused", "configure"),
      diverges: "rejectZeroWindowTest step 1 Configure.configError: expected \"\", got \"windowSize\"",
    },
    Mutant {
      name: "BugAcceptZeroMaxOldWriters",
      run: "rejectZeroMaxOldWritersTest",
      edits: &[("else if (maxOld <= 0) \"maxOldWriters\"", "else if (false) \"maxOldWriters\"")],
      violates: ("zeroConfigRefused", "configure"),
      diverges: "rejectZeroMaxOldWritersTest step 1 Configure.configError: expected \"\", got \"maxOldWriters\"",
    },
    Mutant {
      name: "BugIgnoreNumberThatGoesBack",
      run: "repairGoesBackTest",
      edits: &[("else if (row.seq < f.seq) rejectRow(f, c.mode, row)", "else if (false) rejectRow(f, c.mode, row)")],
      violates: ("matchesPekko", "push"),
      diverges: "repairGoesBackTest step 5 Push.warnings: expected 0, got 1",
    },
    Mutant {
      name: "BugRejectEqualNumber",
      run: "restartsKeepHistoryTest",
      edits: &[("else if (row.seq < f.seq) rejectRow", "else if (row.seq <= f.seq) rejectRow")],
      violates: ("correctHistoryIsKept", "push"),
      diverges: "restartsKeepHistoryTest step 4 Push.emitted: expected [{\"seq\":1,\"writer\":\"\"}], got [{\"seq\":1,\"writer\":\"\"},{\"seq\":2,\"writer\":\"d\"}]",
    },
    Mutant {
      name: "BugRejectNewWriter",
      run: "restartsKeepHistoryTest",
      edits: &[(
        "else if (f.writer != row.writer) switchWriter(f, c, row)",
        "else if (f.writer != row.writer) (if (f.writer == \"\") switchWriter(f, c, row) else rejectRow(f, c.mode, row))",
      )],
      violates: ("matchesPekko", "push"),
      diverges: "restartsKeepHistoryTest step 5 Push.emitted: expected [{\"seq\":1,\"writer\":\"\"},{\"seq\":2,\"writer\":\"d\"}], got [{\"seq\":1,\"writer\":\"\"},{\"seq\":2,\"writer\":\"d\"},{\"seq\":2,\"writer\":\"d\"}]",
    },
    Mutant {
      name: "BugDiscardWithoutWarning",
      run: "repairGoesBackTest",
      edits: &[(
        "warnings: f.warnings + 1,\n      buffer: if (mode",
        "warnings: f.warnings + (if (mode == \"warn\") 1 else 0),\n      buffer: if (mode",
      )],
      violates: ("lossIsReported", "push"),
      diverges: "repairGoesBackTest step 5 Push.warnings: expected 0, got 1",
    },
    Mutant {
      name: "BugWarnDiscards",
      run: "warnGoesBackTest",
      edits: &[("buffer: if (mode == \"warn\") f.buffer.append(row) else f.buffer", "buffer: f.buffer")],
      violates: ("warnKeepsEverything", "push"),
      diverges: "warnGoesBackTest step 5 Flush.emitted: expected [{\"seq\":1,\"writer\":\"a\"},{\"seq\":3,\"writer\":\"a\"}], got [{\"seq\":1,\"writer\":\"a\"},{\"seq\":3,\"writer\":\"a\"},{\"seq\":2,\"writer\":\"a\"}]",
    },
    Mutant {
      name: "BugFailKeepsGoing",
      run: "failGoesBackTest",
      edits: &[("if (mode == \"fail\") cancel(f)", "if (false) cancel(f)")],
      violates: ("matchesPekko", "push"),
      diverges: "failGoesBackTest step 4 Push.failed: expected false, got true",
    },
    Mutant {
      name: "BugWarnKeepsHighestNumber",
      run: "overlapWarnTest",
      edits: &[("      seq: row.seq,\n    }\n  }\n\n  pure def judge", "      seq: if (row.seq < f.seq) f.seq else row.seq,\n    }\n  }\n\n  pure def judge")],
      violates: ("matchesPekko", "push"),
      diverges: "overlapWarnTest step 5 Push.warnings: expected 3, got 2",
    },
    Mutant {
      name: "BugForgetNewestWriter",
      run: "forgottenWriterTest",
      edits: &[("if (grown.length() > maxOld) grown.tail() else grown", "if (grown.length() > maxOld) writers else grown")],
      violates: ("matchesPekko", "push"),
      diverges: "forgottenWriterTest step 7 Push.warnings: expected 2, got 1",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Filter::default);
}
