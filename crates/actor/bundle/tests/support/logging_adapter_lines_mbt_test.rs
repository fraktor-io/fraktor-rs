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

//! Replays crates/actor/kernel/specs/interface/logging_adapter_lines_contract.qnt (#4005): each step has the kernel
//! write the line that the spec picks, in an actor system of its own. The questions that the filter of the user gets
//! and the events on the event stream must be those of the spec.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use super::log_lines::{entry, write, Conditions, Line, Profile, Source, LATE, OF_THE_STREAM, OF_THE_SYSTEM, STRAIGHT};
use super::{Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/interface/logging_adapter_lines_contract.qnt";
const MODEL: &str = "logging_adapter_lines_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (50, 20);
/// The same for the walks of a broken model that reach each line of the system.
const MUTANT_WALKS: (usize, usize) = (300, 2);
/// The same for a broken model of the few other lines.
const SHORT_MUTANT_WALKS: (usize, usize) = (60, 2);

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Level {
  #[serde(rename = "OffLevel")]
  Off,
  #[serde(rename = "ErrorLevel")]
  Error,
  #[serde(rename = "WarningLevel")]
  Warning,
  #[serde(rename = "InfoLevel")]
  Info,
  #[serde(rename = "DebugLevel")]
  Debug,
}

impl From<Level> for LogLevel {
  fn from(level: Level) -> Self {
    match level {
      | Level::Off => LogLevel::Off,
      | Level::Error => LogLevel::Error,
      | Level::Warning => LogLevel::Warning,
      | Level::Info => LogLevel::Info,
      | Level::Debug => LogLevel::Debug,
    }
  }
}

/// A question or an event of the spec.
#[derive(Clone, Copy, Debug, Deserialize)]
struct Entry {
  line: Line,
  level: Level,
  source: Source,
}

fn told(line: Line, entry: &str) -> String {
  format!("{line:?}: {entry}")
}

impl From<Entry> for String {
  fn from(Entry { line, level, source }: Entry) -> Self {
    told(line, &entry(level.into(), source.text()))
  }
}

/// What came of the line of a step, in the order of the questions and of the events.
#[derive(Clone, Debug, Default)]
struct Observed {
  asked: Vec<String>,
  published: Vec<String>,
}

#[derive(Deserialize)]
struct ModelState {
  asked: Vec<Entry>,
  published: Vec<Entry>,
}

impl<'de> Deserialize<'de> for Observed {
  fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    ModelState::deserialize(deserializer).map(|ModelState { asked, published }| Self {
      asked: asked.into_iter().map(String::from).collect(),
      published: published.into_iter().map(String::from).collect(),
    })
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![("asked", list(&self.asked)), ("published", list(&self.published))]
  }
}

fn list(entries: &[String]) -> String {
  format!("[{}]", entries.join(", "))
}

/// The value that a step picked for `name`.
fn picked<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("the step picks no `{name}`"));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("`{name}` is not of the spec: {error}"))
}

#[derive(Default)]
struct Kernel {
  observed: Observed,
  /// The action, the line and the answer of the user that the walks have had.
  written: Rc<RefCell<BTreeSet<(String, Line, bool)>>>,
  trail: Rc<RefCell<Trail>>,
}

impl ReplayDriver for Kernel {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    if action == "init" {
      self.observed = Observed::default();
      return Ok(());
    }
    let line: Line = picked(step, "line");
    let conditions = Conditions {
      user_allows: picked(step, "userAllows"),
      stream_level: picked::<Level>(step, "streamLevel").into(),
      loggers_stopped: match action {
        | "writeLateLine" | "mutantLateDefaultFilter" => true,
        | "writeLine" => false,
        | action if action.starts_with("mutant") => false,
        | other => panic!("the replay has no action {other}"),
      },
    };
    self.written.borrow_mut().insert((action.to_string(), line, conditions.user_allows));
    let written = write(line, conditions);
    let tell = |entries: Vec<String>| entries.iter().map(|entry| told(line, entry)).collect();
    self.observed = Observed { asked: tell(written.asked), published: tell(written.published) };
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Compared::observed(self.observed.clone(), &self.trail))
  }
}

impl State<Kernel> for Compared<Observed> {
  fn from_driver(driver: &Kernel) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Kernel {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`. Returns where the kernel leaves the model, and what the walks have had it write.
fn replay(step: &str, walks: (usize, usize), mode: ReplayMode) -> (Differences, BTreeSet<(String, Line, bool)>) {
  let driver = Kernel::default();
  let (trail, written) = (Rc::clone(&driver.trail), Rc::clone(&driver.written));
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(walks.0),
      max_steps: Some(walks.1),
      seed: "0x4005".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, walks.0 * (walks.1 + 1), "{step}: every step of every walk is replayed");
  let written = written.borrow().clone();
  (differences, written)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (differences, written) = replay("step", WALKS, mode);
  assert_eq!(differences, Differences::new(), "the kernel leaves the model");
  let all = OF_THE_SYSTEM.iter().chain(&OF_THE_STREAM).chain(&STRAIGHT).map(|(line, ..)| ("writeLine", *line));
  let late = LATE.iter().map(|(line, ..)| ("writeLateLine", *line));
  let expected: BTreeSet<_> = all
    .chain(late)
    .flat_map(|(action, line)| [true, false].map(|user_allows| (action.to_string(), line, user_allows)))
    .collect();
  assert_eq!(written, expected, "the walks write every line for both answers of the user");
}

/// What a broken model has of the entry of a line, for the questions or for the events, and what the kernel has.
type Counts = (&'static str, usize, usize);

const ASKED: &str = "asked";
const PUBLISHED: &str = "published";

/// Each broken model must part from the kernel at its own step alone, and there for every line that it breaks.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let cases: [(&str, &str, &[Profile], &[Counts]); 7] = [
    ("mutantStepUnasked", "mutantUnasked", &OF_THE_SYSTEM, &[(ASKED, 0, 1), (PUBLISHED, 1, 0)]),
    ("mutantStepAskedTwice", "mutantAskedTwice", &OF_THE_SYSTEM, &[(ASKED, 2, 1)]),
    ("mutantStepHeldBackByStream", "mutantHeldBackByStream", &OF_THE_SYSTEM, &[(PUBLISHED, 0, 1)]),
    ("mutantStepLateDefaultFilter", "mutantLateDefaultFilter", &LATE, &[(ASKED, 0, 1), (PUBLISHED, 1, 0)]),
    ("mutantStepStreamLineAsksUser", "mutantStreamLineAsksUser", &OF_THE_STREAM, &[(ASKED, 1, 0), (PUBLISHED, 0, 1)]),
    ("mutantStepStreamLineUnasked", "mutantStreamLineUnasked", &OF_THE_STREAM, &[(PUBLISHED, 1, 0)]),
    ("mutantStepStraightLineAsksUser", "mutantStraightLineAsksUser", &STRAIGHT, &[(ASKED, 1, 0), (PUBLISHED, 0, 1)]),
  ];
  for (walk, mutant, lines, counts) in cases {
    let differences = lines.iter().flat_map(|(line, level, source)| {
      let entries = |count| list(&vec![told(*line, &entry(*level, source.text())); count]);
      counts.iter().map(move |(field, model, kernel)| (*field, entries(*model), entries(*kernel)))
    });
    let expected = BTreeMap::from([(mutant.to_string(), differences.collect::<BTreeSet<_>>())]);
    let walks = if lines.len() > 10 { MUTANT_WALKS } else { SHORT_MUTANT_WALKS };
    let mut found = BTreeMap::<String, BTreeSet<_>>::new();
    for (action, fields) in replay(walk, walks, mode).0 {
      found.entry(action).or_default().extend(fields);
    }
    assert_eq!(found, expected, "{walk} parts at `{mutant}` for each of its lines");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn logging_adapter_lines_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn logging_adapter_lines_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn logging_adapter_lines_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn logging_adapter_lines_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
