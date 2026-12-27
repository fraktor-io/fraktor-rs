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

//! Replays the runs of `specs/stdout_logger.qnt` on a real [`EventStream`]
//! (#1187), and rejects the runs of each mutant of the spec.
//!
//! Each run gets a stream made from a system. The compared state is read from
//! the stream: `subs` (the levels whose channel reaches the standard out
//! logger) and `level` (the saved level, 0 when none is saved).

use alloc::{
  collections::BTreeSet,
  format,
  string::{String, ToString},
  vec::Vec,
};

use serde::Deserialize;

use super::super::EventStream;
use crate::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{std_out::StandardOutLogger, LogLevel, LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
  },
  event::EventLogLevel,
  sync::Arc,
  tests::ChannelBoundary,
};

use alloc::vec;
#[derive(Debug, Deserialize, PartialEq)]
struct Row {
  action: String,
  subs: BTreeSet<i64>,
  level: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  system_life_test: Option<Vec<Row>>,
  default_loggers_take_it_off_test: Option<Vec<Row>>,
  default_loggers_naming_it_keep_it_test: Option<Vec<Row>>,
}

fn runs(fixture: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(fixture).expect("decode the stdout logger traces");
  [
    ("systemLifeTest", runs.system_life_test),
    ("defaultLoggersTakeItOffTest", runs.default_loggers_take_it_off_test),
    ("defaultLoggersNamingItKeepItTest", runs.default_loggers_naming_it_keep_it_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

const LEVELS: [(i64, EventLogLevel); 4] =
  [(1, EventLogLevel::Error), (2, EventLogLevel::Warning), (3, EventLogLevel::Info), (4, EventLogLevel::Debug)];

fn observe(stream: &EventStream, action: &str) -> Row {
  let stdout = StandardOutLogger::actor_ref();
  let subs = LEVELS
    .iter()
    .filter(|(_, level)| stream.bus.recipients(level.event_class()).contains(&stdout))
    .map(|(id, _)| *id)
    .collect();
  let level = stream
    .log_level()
    .and_then(|saved| LEVELS.iter().find(|(_, level)| LogLevel::from(*level) == saved))
    .map_or(0, |(id, _)| *id);
  Row { action: action.to_string(), subs, level }
}

/// Where a replay leaves the run: a row no call reproduces, or the first row
/// whose state the stream does not reach.
#[derive(Debug, PartialEq)]
enum Departure {
  NoCall { step: usize, action: String },
  Differs { step: usize, expected: Row, observed: Row },
}

/// Replays `rows`, answering the first row the stream departs from.
fn replay(rows: &[Row]) -> Result<(), Departure> {
  let setup =
    ActorSystemSetup::empty().and(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let system = ActorSystem::with_setup("StdoutLoggerMbt", Arc::new(ChannelBoundary::new()), setup);
  let stream = EventStream::new(system.downgrade(), false);
  for (step, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" => {},
      | "startStdoutLogger" => stream.start_stdout_logger(LogLevel::Warning),
      | "startConfiguredLoggersWith(\"none\")" => {
        stream.start_configured_loggers(&LoggersSetup::defaults(), LogLevel::Info).expect("the loggers start");
      },
      | "startDefaultLoggersWith(\"none\", false)" => {
        stream.start_default_loggers(&[], LogLevel::Info).expect("the loggers start")
      },
      | "startDefaultLoggersWith(\"none\", true)" => {
        stream.start_default_loggers(&[StandardOutLogger::actor_ref()], LogLevel::Info).expect("the loggers start");
      },
      | "stopDefaultLoggersWith(\"none\")" => drop(stream.stop_default_loggers()),
      | other => return Err(Departure::NoCall { step, action: other.to_string() }),
    }
    let observed = observe(&stream, &row.action);
    if observed != *row {
      let expected = Row { action: row.action.clone(), subs: row.subs.clone(), level: row.level };
      return Err(Departure::Differs { step, expected, observed });
    }
  }
  Ok(())
}

#[test]
fn stdout_logger_replays_the_runs() {
  let runs = runs(include_str!("../../../../bundle/tests/stdout_logger_traces.json"));
  assert_eq!(runs.len(), 3, "the fixture holds the three runs");
  for (run, rows) in runs {
    if let Err(departure) = replay(&rows) {
      panic!("{run} {departure:?}");
    }
  }
}

// Negative control: each mutant, written by scripts/quint_run_fixtures.py,
// breaks one of the three points, and the real stream departs from its run at
// the action the mutant breaks, with the state the original reaches there.
#[test]
fn stdout_logger_rejects_each_mutant() {
  for (mutant, fixture, step, action, subs, level) in [
    (
      "keep_after_start",
      include_str!("../../../../bundle/tests/stdout_logger_keep_after_start_traces.json"),
      2,
      "startConfiguredLoggersWith(\"none\")",
      &[][..],
      3,
    ),
    (
      "default_keeps",
      include_str!("../../../../bundle/tests/stdout_logger_default_keeps_traces.json"),
      2,
      "startDefaultLoggersWith(\"none\", false)",
      &[][..],
      3,
    ),
    (
      "no_resetup",
      include_str!("../../../../bundle/tests/stdout_logger_no_resetup_traces.json"),
      3,
      "stopDefaultLoggersWith(\"none\")",
      &[1, 2][..],
      2,
    ),
  ] {
    let runs = runs(fixture);
    assert!(!runs.is_empty(), "{mutant}: the fixture holds runs of the mutant");
    for (run, rows) in runs {
      let departure = replay(&rows).expect_err(&format!("{mutant} {run}: the stream follows the mutant"));
      let Departure::Differs { step: departed, expected, observed } = departure else {
        panic!("{mutant} {run}: a row has no call: {departure:?}");
      };
      assert_eq!((departed, expected.action.as_str()), (step, action), "{mutant} {run}: departs elsewhere");
      let observed_subs: Vec<i64> = observed.subs.into_iter().collect();
      assert_eq!(
        (observed_subs.as_slice(), observed.level),
        (subs, level),
        "{mutant} {run}: the stream reaches another state"
      );
    }
  }
}
