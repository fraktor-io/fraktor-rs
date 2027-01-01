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

//! Replays `../kernel/specs/interface/system_log_filter_contract.qnt` against a real
//! `ActorSystem` whose scheduler runs on a thread of its own (#3990).
//!
//! The lines are the events that came to a subscriber of the event stream, and the
//! questions are those that the filter of the user got. Each has the source that the model
//! gives it (#4006).

mod support {
  mod replay_trail;
  mod spawner_boundary;
  mod system_log;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use system_log::{Allowed, LogLine, Question, SystemLog, DISPATCHER, DISPATCHER_CLASS, SYSTEM_CLASS};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Allowed, Compared, Differences, Fields, LogLine, Question, SystemLog, Trail};
use support::{DISPATCHER, DISPATCHER_CLASS, SYSTEM_CLASS};

const SPEC: &str = "../kernel/specs/interface/system_log_filter_contract.qnt";
const SEED: &str = "0x3990";
const SAMPLES: usize = 30;
const STEPS: usize = 12;
/// A mutant shows at its first step, so its walks are few and short.
const MUTANT_SAMPLES: usize = 3;
const MUTANT_STEPS: usize = 4;

const NOTHING: Allowed = Allowed { errors: false, warnings: false, infos: false };
const EVERYTHING: Allowed = Allowed { errors: true, warnings: true, infos: true };

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Line {
  TickRaised,
  TaskFailed,
  ThreadFailed,
  ThreadReplaced,
  ThreadNotReplaced,
  Uncaught,
  CloseTimedOut,
}

impl Line {
  const ALL: [Self; 7] = [
    Self::TickRaised,
    Self::TaskFailed,
    Self::ThreadFailed,
    Self::ThreadReplaced,
    Self::ThreadNotReplaced,
    Self::Uncaught,
    Self::CloseTimedOut,
  ];

  /// The level and the beginning of the message of the event.
  fn event(self) -> (LogLevel, &'static str) {
    match self {
      | Self::TickRaised => (LogLevel::Warning, "requirement failed: minimum supported pekko.scheduler.tick-duration"),
      | Self::TaskFailed => (LogLevel::Error, "exception while executing timer task"),
      | Self::ThreadFailed => (LogLevel::Error, "exception on LARS’ timer thread"),
      | Self::ThreadReplaced => (LogLevel::Info, "starting new LARS thread"),
      | Self::ThreadNotReplaced => (LogLevel::Error, "LARS cannot start new thread, ship’s going down!"),
      | Self::Uncaught => (LogLevel::Error, "Uncaught error from thread ["),
      | Self::CloseTimedOut => (LogLevel::Error, "Future timed out after ["),
    }
  }

  fn of(line: &LogLine) -> Self {
    let is_the_event = |candidate: &Self| {
      let (level, message) = candidate.event();
      line.level == level && line.message.starts_with(message)
    };
    Self::ALL.into_iter().find(is_the_event).unwrap_or_else(|| panic!("the model has no such line: {line:?}"))
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Level {
  #[serde(rename = "ErrorLevel")]
  Error,
  #[serde(rename = "WarningLevel")]
  Warning,
  #[serde(rename = "InfoLevel")]
  Info,
}

impl Level {
  fn of(level: LogLevel) -> Self {
    match level {
      | LogLevel::Error => Self::Error,
      | LogLevel::Warning => Self::Warning,
      | LogLevel::Info => Self::Info,
      | other => panic!("the system asks the filter for {other:?}"),
    }
  }
}

/// Who writes a line or asks the filter.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Source {
  #[serde(rename = "SystemSource")]
  System,
  #[serde(rename = "DispatcherSource")]
  Dispatcher,
  /// A source or a class that the model does not know.
  #[serde(skip)]
  Other(String),
}

impl Source {
  fn of_line(line: &LogLine) -> Self {
    match (line.source.as_str(), line.class) {
      | (source, SYSTEM_CLASS) if source == SystemLog::source() => Self::System,
      | (DISPATCHER, DISPATCHER_CLASS) => Self::Dispatcher,
      | (source, class) => Self::Other(format!("line of {source}, class {class}")),
    }
  }

  fn of_question(question: &Question) -> Self {
    match (question.source.as_str(), question.class) {
      | (source, None) if source == SystemLog::source() => Self::System,
      | (source, class) => Self::Other(format!("question of {source}, class {class:?}")),
    }
  }
}

/// What the last action asked the filter and published, and from which sources.
#[derive(Clone, Debug, Default, Deserialize)]
struct Written {
  asked: Vec<Level>,
  lines: Vec<Line>,
  sources: BTreeSet<Source>,
}

#[derive(Clone, Debug, Deserialize)]
struct Observed {
  state: Written,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("asked", format!("{:?}", self.state.asked)),
      ("lines", format!("{:?}", self.state.lines)),
      ("sources", format!("{:?}", self.state.sources)),
    ]
  }
}

/// What the walks have reached.
#[derive(Clone, Debug, Default)]
struct Reached {
  /// Each published line, and whether the filter lets its level pass.
  published: BTreeSet<(Line, bool)>,
  /// The actions with a line that the filter refused.
  refused: BTreeSet<String>,
}

struct Bench {
  log: SystemLog,
  allowed: Allowed,
}

impl Bench {
  fn start(allowed: Allowed, is_tick_raised: bool) -> Self {
    Self { log: SystemLog::start(allowed, is_tick_raised), allowed }
  }

  fn is_allowed(&self, line: Line) -> bool {
    match line {
      | Line::TickRaised => self.allowed.warnings,
      | Line::ThreadReplaced => self.allowed.infos,
      | _ => self.allowed.errors,
    }
  }
}

struct LogDriver {
  trail: Rc<RefCell<Trail>>,
  reached: Rc<RefCell<Reached>>,
  bench: Option<Bench>,
  written: Written,
}

impl LogDriver {
  fn log(&mut self) -> QuintResult<&mut SystemLog> {
    let bench = self.bench.as_mut().ok_or_else(|| io::Error::other("no system has started"))?;
    Ok(&mut bench.log)
  }

  /// Reads what the last action has written.
  fn read(&mut self, action: &str) {
    let Some(bench) = &self.bench else {
      self.written = Written::default();
      return;
    };
    let (asked, lines) = (bench.log.take_asked(), bench.log.take_lines());
    self.written = Written {
      asked: asked.iter().map(|question| Level::of(question.level)).collect(),
      lines: lines.iter().map(Line::of).collect(),
      sources: asked.iter().map(Source::of_question).chain(lines.iter().map(Source::of_line)).collect(),
    };
    let mut reached = self.reached.borrow_mut();
    reached.published.extend(self.written.lines.iter().map(|line| (*line, bench.is_allowed(*line))));
    if self.written.asked.len() > self.written.lines.len() {
      reached.refused.insert(action.to_owned());
    }
  }
}

fn pick(step: &dyn StepView, name: &str) -> QuintResult<bool> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(bool::deserialize(value.clone())?)
}

impl State<LogDriver> for Compared<Observed> {
  fn from_driver(driver: &LogDriver) -> QuintResult<Self> {
    Ok(Self::observed(Observed { state: driver.written.clone() }, &driver.trail))
  }
}

impl ReplayDriver for LogDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" | "release" => self.bench = None,
      | "start" => {
        let allowed =
          Allowed { errors: pick(step, "errors")?, warnings: pick(step, "warnings")?, infos: pick(step, "infos")? };
        self.bench = Some(Bench::start(allowed, pick(step, "isTickRaised")?));
      },
      | "mutantStartRefusing" => self.bench = Some(Bench::start(NOTHING, false)),
      | "mutantStartAllowing" => self.bench = Some(Bench::start(EVERYTHING, false)),
      | "mutantTickRaisedUnasked" => self.bench = Some(Bench::start(NOTHING, true)),
      | "mutantTickRaisedByDispatcher" => self.bench = Some(Bench::start(EVERYTHING, true)),
      | "failRun" | "mutantUncaughtUnasked" => self.log()?.fail_a_run(),
      | "failThread"
      | "mutantThreadFailedUnasked"
      | "mutantThreadReplacedUnasked"
      | "mutantThreadFailedByDispatcher" => self.log()?.fail_the_thread(),
      | "failLastThread" | "mutantThreadNotReplacedUnasked" => self.log()?.fail_the_last_thread(),
      | "end" => self.log()?.end(),
      | "endWithAFailingTask" | "mutantTaskFailedUnasked" | "mutantTaskFailedAskedByDispatcher" => {
        self.log()?.end_with_a_failing_task();
      },
      | "endWithATaskThatRunsOn" | "mutantCloseTimedOutAsked" | "mutantCloseTimedOutBySystem" => {
        self.log()?.end_with_a_task_that_runs_on();
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    self.read(action);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for LogDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays `samples` walks of the model that take `step`.
fn replay(step: &str, samples: usize, steps: usize, mode: ReplayMode) -> (Differences, Reached) {
  let trail = Rc::<RefCell<Trail>>::default();
  let reached = Rc::<RefCell<Reached>>::default();
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("system_log_filter_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_owned(),
    },
  };
  let driver =
    LogDriver { trail: Rc::clone(&trail), reached: Rc::clone(&reached), bench: None, written: Written::default() };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (_, differences) = trail.borrow().outcome();
  let reached = reached.borrow().clone();
  (differences, reached)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (differences, reached) = replay("step", SAMPLES, STEPS, mode);
  assert_eq!(differences, Differences::new(), "the log of the system follows the model");
  let mut published = BTreeSet::from(Line::ALL.map(|line| (line, true)));
  published.insert((Line::CloseTimedOut, false));
  assert_eq!(reached.published, published, "the walks publish each line, and the timeout in spite of the filter");
  let refused = ["start", "failRun", "failThread", "failLastThread", "endWithAFailingTask"];
  assert_eq!(reached.refused, refused.map(str::to_owned).into(), "the filter refuses a line of each action");
}

/// Each broken model that asks too little or too much parts from the system at its own
/// action, in what it asks and publishes.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let mutants = [
    ("TickRaisedUnasked", ("[]", "[Warning]"), ("[TickRaised]", "[]")),
    ("TaskFailedUnasked", ("[]", "[Error]"), ("[TaskFailed]", "[]")),
    ("ThreadFailedUnasked", ("[Info, Error]", "[Error, Info, Error]"), ("[ThreadFailed]", "[]")),
    ("ThreadReplacedUnasked", ("[Error, Error]", "[Error, Info, Error]"), ("[ThreadReplaced]", "[]")),
    (
      "ThreadNotReplacedUnasked",
      ("[Error, Info, Error]", "[Error, Info, Error, Error]"),
      ("[ThreadNotReplaced]", "[]"),
    ),
    ("UncaughtUnasked", ("[]", "[Error]"), ("[Uncaught]", "[]")),
    ("CloseTimedOutAsked", ("[Error]", "[]"), ("[]", "[CloseTimedOut]")),
  ];
  for (name, asked, lines) in mutants {
    assert_rejects(name, &[("asked", asked.0, asked.1), ("lines", lines.0, lines.1)], mode);
  }
}

/// A broken model that gives a line or a question to the wrong source parts from the
/// system in the source alone.
fn assert_rejects_each_wrong_source(mode: ReplayMode) {
  let mutants = [
    ("TickRaisedByDispatcher", "{System, Dispatcher}", "{System}"),
    ("TaskFailedAskedByDispatcher", "{Dispatcher}", "{System}"),
    ("ThreadFailedByDispatcher", "{System, Dispatcher}", "{System}"),
    ("CloseTimedOutBySystem", "{System}", "{Dispatcher}"),
  ];
  for (name, model, system) in mutants {
    assert_rejects(name, &[("sources", model, system)], mode);
  }
}

fn assert_rejects(name: &str, found: &[(&'static str, &str, &str)], mode: ReplayMode) {
  let (step, action) = (format!("mutantStep{name}"), format!("mutant{name}"));
  let (differences, _) = replay(&step, MUTANT_SAMPLES, MUTANT_STEPS, mode);
  assert_eq!(differences, differences_after(&action, found), "{step} differs after `{action}`");
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_log_filter_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_log_filter_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
  assert_rejects_each_wrong_source(mode_of_the_run());
}

#[test]
fn system_log_filter_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn system_log_filter_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
  assert_rejects_each_wrong_source(ReplayMode::Cache);
}
