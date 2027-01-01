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
//! gives it (#4006). The dispatchers of the system have real pools, and a real circuit breaker
//! notifies its listeners on one of them (#4056).

mod support {
  mod failing_work;
  mod replay_trail;
  mod spawner_boundary;
  mod system_log;
  pub(super) use failing_work::{Deed, InPlace, Notifier, Work};
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use system_log::{
    Allowed, LogLine, Question, SystemLog, DISPATCHER, DISPATCHER_CLASS, INVOCATION, SYSTEM_CLASS,
  };
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{
  differences_after, Allowed, Compared, Deed, Differences, Fields, InPlace, LogLine, Notifier, Question, SystemLog,
  Trail, Work, DISPATCHER, DISPATCHER_CLASS, INVOCATION, SYSTEM_CLASS,
};

const SPEC: &str = "../kernel/specs/interface/system_log_filter_contract.qnt";
const SEED: &str = "0x3990";
const SAMPLES: usize = 30;
const STEPS: usize = 12;
/// The walks of `workStep`, which reach each failing work and each refusal with and without the filter.
const WORK_SAMPLES: usize = 52;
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
  InvocationFailed,
  FailureReported,
}

impl Line {
  const ALL: [Self; 9] = [
    Self::TickRaised,
    Self::TaskFailed,
    Self::ThreadFailed,
    Self::ThreadReplaced,
    Self::ThreadNotReplaced,
    Self::Uncaught,
    Self::CloseTimedOut,
    Self::InvocationFailed,
    Self::FailureReported,
  ];

  /// The lines that come without a question to the filter.
  const PUBLISHED_DIRECTLY: [Self; 3] = [Self::CloseTimedOut, Self::InvocationFailed, Self::FailureReported];

  /// The level and the beginning of the message of the event. The message of a failure is
  /// that of the work, so its source tells it.
  fn event(self) -> (LogLevel, &'static str) {
    match self {
      | Self::TickRaised => (LogLevel::Warning, "requirement failed: minimum supported pekko.scheduler.tick-duration"),
      | Self::TaskFailed => (LogLevel::Error, "exception while executing timer task"),
      | Self::ThreadFailed => (LogLevel::Error, "exception on LARS’ timer thread"),
      | Self::ThreadReplaced => (LogLevel::Info, "starting new LARS thread"),
      | Self::ThreadNotReplaced => (LogLevel::Error, "LARS cannot start new thread, ship’s going down!"),
      | Self::Uncaught => (LogLevel::Error, "Uncaught error from thread ["),
      | Self::CloseTimedOut => (LogLevel::Error, "Future timed out after ["),
      | Self::InvocationFailed | Self::FailureReported => (LogLevel::Error, ""),
    }
  }

  fn of(line: &LogLine) -> Self {
    let is_the_event = |candidate: &Self| {
      let (level, message) = candidate.event();
      let is_its_source = match candidate {
        | Self::InvocationFailed => line.source == INVOCATION,
        | Self::FailureReported => line.source == DISPATCHER,
        | _ => true,
      };
      line.level == level && line.message.starts_with(message) && is_its_source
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
  #[serde(rename = "InvocationSource")]
  Invocation,
  /// A source or a class that the model does not know.
  #[serde(skip)]
  Other(String),
}

impl Source {
  fn of_line(line: &LogLine) -> Self {
    match (line.source.as_str(), line.class) {
      | (source, SYSTEM_CLASS) if source == SystemLog::source() => Self::System,
      | (DISPATCHER, DISPATCHER_CLASS) => Self::Dispatcher,
      | (INVOCATION, DISPATCHER_CLASS) => Self::Invocation,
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

/// What the last action asked the filter and published, from which sources, and what else one sees of it.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Written {
  asked: Vec<Level>,
  lines: Vec<Line>,
  sources: BTreeSet<Source>,
  is_replaced: bool,
  rounds: usize,
  offered: usize,
  is_told: bool,
}

#[derive(Clone, Debug, Deserialize)]
struct Observed {
  state: Written,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let Written { asked, lines, sources, is_replaced, rounds, offered, is_told } = &self.state;
    vec![
      ("asked", format!("{asked:?}")),
      ("lines", format!("{lines:?}")),
      ("sources", format!("{sources:?}")),
      ("isReplaced", is_replaced.to_string()),
      ("rounds", rounds.to_string()),
      ("offered", offered.to_string()),
      ("isTold", is_told.to_string()),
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
  /// The work that failed, whether the log handler was broken, and whether the filter lets an error pass.
  failed: BTreeSet<(Work, bool, bool)>,
  /// The work that failed on the thread of its caller.
  failed_in_place: BTreeSet<InPlace>,
  /// Who notified the listeners that were refused, and whether the filter lets an error pass.
  notified: BTreeSet<(Notifier, bool)>,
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

  fn fail_work(&mut self, work: Work, is_handler_broken: bool) -> QuintResult<Deed> {
    let deed = self.log()?.fail_work(work, is_handler_broken);
    let errors = self.bench.as_ref().is_some_and(|bench| bench.allowed.errors);
    self.reached.borrow_mut().failed.insert((work, is_handler_broken, errors));
    Ok(deed)
  }

  fn fail_in_place(&mut self, work: InPlace) -> QuintResult<Deed> {
    self.reached.borrow_mut().failed_in_place.insert(work);
    Ok(self.log()?.fail_in_place(work))
  }

  fn refuse_listener(&mut self, by: Notifier) -> QuintResult<Deed> {
    let deed = self.log()?.refuse_listener(by);
    let errors = self.bench.as_ref().is_some_and(|bench| bench.allowed.errors);
    self.reached.borrow_mut().notified.insert((by, errors));
    Ok(deed)
  }

  /// Reads what the last action has written besides its `deed`.
  fn read(&mut self, action: &str, deed: Deed) {
    let Some(bench) = &self.bench else {
      self.written = Written::default();
      return;
    };
    let Deed { is_replaced, rounds, offered, is_told } = deed;
    let (asked, lines) = (bench.log.take_asked(), bench.log.take_lines());
    self.written = Written {
      asked: asked.iter().map(|question| Level::of(question.level)).collect(),
      lines: lines.iter().map(Line::of).collect(),
      sources: asked.iter().map(Source::of_question).chain(lines.iter().map(Source::of_line)).collect(),
      is_replaced,
      rounds,
      offered,
      is_told,
    };
    let mut reached = self.reached.borrow_mut();
    reached.published.extend(self.written.lines.iter().map(|line| (*line, bench.is_allowed(*line))));
    let logged = self.written.lines.iter().filter(|line| !Line::PUBLISHED_DIRECTLY.contains(line)).count();
    if self.written.asked.len() > logged {
      reached.refused.insert(action.to_owned());
    }
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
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
    let mut deed = Deed::default();
    match action {
      | "init" | "release" => self.bench = None,
      | "start" => {
        // `workStep` picks the errors alone.
        let picks_all = step.nondet_pick("warnings").is_some();
        let other = |name| if picks_all { pick(step, name) } else { Ok(false) };
        let allowed = Allowed { errors: pick(step, "errors")?, warnings: other("warnings")?, infos: other("infos")? };
        self.bench = Some(Bench::start(allowed, other("isTickRaised")?));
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
      | "failWork" => deed = self.fail_work(pick(step, "work")?, pick(step, "isHandlerBroken")?)?,
      | "failInPlace" => deed = self.fail_in_place(pick(step, "inPlace")?)?,
      | "refuseListener" => deed = self.refuse_listener(pick(step, "by")?)?,
      | "mutantUncaughtIsLost" => deed = self.fail_work(Work::ThreadPoolTask, true)?,
      | "mutantRoundIsLoggedTwice" | "mutantRoundGoesOn" => deed = self.fail_work(Work::RepeatingRound, true)?,
      | "mutantListenerIsReported" => deed = self.fail_work(Work::BreakerListener, true)?,
      | "mutantListenerFailsItsCaller" => deed = self.fail_in_place(InPlace::Listener)?,
      | "mutantRoundFailsItsCaller" => deed = self.fail_in_place(InPlace::Round)?,
      | "mutantLaterListenersRun" | "mutantRefusalIsReported" => deed = self.refuse_listener(Notifier::Fail)?,
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    self.read(action, deed);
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
  published.extend(Line::PUBLISHED_DIRECTLY.map(|line| (line, false)));
  assert_eq!(reached.published, published, "the walks publish each line, and three of them in spite of the filter");
  let refused = ["start", "failRun", "failThread", "failLastThread", "endWithAFailingTask", "failWork"];
  assert_eq!(reached.refused, refused.map(str::to_owned).into(), "the filter refuses a line of each action");
}

fn assert_failing_work_matches_the_model(mode: ReplayMode) {
  let (differences, reached) = replay("workStep", WORK_SAMPLES, STEPS, mode);
  assert_eq!(differences, Differences::new(), "failing work and refused listeners follow the model");
  let both = [false, true];
  let works = [
    Work::ThreadPoolTask,
    Work::ForkJoinTask,
    Work::PinnedTask,
    Work::AffinityTask,
    Work::RepeatingRound,
    Work::BreakerListener,
  ];
  let failed = works.into_iter().flat_map(|work| both.map(|broken| both.map(|errors| (work, broken, errors))));
  assert_eq!(reached.failed, failed.flatten().collect(), "each work fails with each log handler and each filter");
  assert_eq!(reached.failed_in_place, [InPlace::Round, InPlace::Listener].into(), "each work fails in place");
  let notifiers = [
    Notifier::Fail,
    Notifier::Succeed,
    Notifier::RefusedCall,
    Notifier::ResetTimer,
    Notifier::UntimedCall,
    Notifier::TimedCall,
  ];
  let notified = notifiers.into_iter().flat_map(|by| both.map(|errors| (by, errors)));
  assert_eq!(reached.notified, notified.collect(), "each notifier is refused with each filter");
}

/// A field with its value in the model and in the system.
type FieldDifference = (&'static str, &'static str, &'static str);

/// Each broken model parts from the system at its own action, in what it asks and
/// publishes, or in what else one sees of the action.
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
  let mutants_of_work: [(&str, &[FieldDifference]); 8] = [
    ("UncaughtIsLost", &[("asked", "[]", "[Error]"), ("sources", "{Invocation}", "{System, Invocation}")]),
    ("RoundIsLoggedTwice", &[("lines", "[InvocationFailed, InvocationFailed]", "[InvocationFailed]")]),
    ("RoundGoesOn", &[("rounds", "2", "1")]),
    (
      "ListenerIsReported",
      &[
        ("asked", "[]", "[Error]"),
        ("lines", "[FailureReported]", "[InvocationFailed]"),
        ("sources", "{Dispatcher}", "{System, Invocation}"),
      ],
    ),
    ("ListenerFailsItsCaller", &[("offered", "1", "2"), ("isTold", "true", "false")]),
    ("RoundFailsItsCaller", &[("isTold", "true", "false")]),
    ("LaterListenersRun", &[("offered", "2", "1")]),
    (
      "RefusalIsReported",
      &[("lines", "[FailureReported]", "[]"), ("sources", "{Dispatcher}", "{}"), ("isTold", "false", "true")],
    ),
  ];
  for (name, found) in mutants_of_work {
    assert_rejects(name, found, mode);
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
fn failing_work_matches_quint_spec() {
  assert_failing_work_matches_the_model(mode_of_the_run());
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
fn failing_work_matches_cached_walks() {
  assert_failing_work_matches_the_model(ReplayMode::Cache);
}

#[test]
fn system_log_filter_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
  assert_rejects_each_wrong_source(ReplayMode::Cache);
}
