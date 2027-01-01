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

//! The drops of log events with a value that panics as it goes (#3927).
//!
//! A panic that nobody catches ends the process, so each regression test runs its case in a child
//! process with the default settings of a system. Also replays
//! `../kernel/specs/boundary/logged_event_drop_boundary.qnt` against real systems.

mod support {
  mod logged_events;
  mod replay_trail;
  pub(super) use logged_events::{LogEvents, Logging, Publisher, Source, Value};
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::env;
use std::io;
use std::process::Command;
use std::rc::Rc;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::FatalErrorSettings;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, LogEvents, Logging, Publisher, Source, Trail, Value};

const SPEC: &str = "../kernel/specs/boundary/logged_event_drop_boundary.qnt";
const MAIN: &str = "logged_event_drop_boundary";
const SEED: &str = "0x3927";
const WALKS: (usize, usize) = (110, 8);
/// A broken model starts the system, and then takes its mutant.
const MUTANT_WALKS: (usize, usize) = (1, 2);

const IN_CHILD: &str = "FRAKTOR_LOGGED_EVENT_DROP_CHILD";

/// Runs `case` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, logging: Logging, case: fn(&mut LogEvents)) {
  if env::var_os(IN_CHILD).is_some() {
    let mut events = LogEvents::start(logging, FatalErrorSettings::default());
    case(&mut events);
    assert_eq!(events.decisions(), 0, "the drop is no failure of an actor");
    assert!(events.others_run(), "the system goes on");
    return;
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert_eq!(output.status.code(), Some(0), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Checks that `times` values are gone, and that `source` told of each, or nobody did.
fn assert_dropped(events: &LogEvents, times: usize, source: Source) {
  let errors = if source == Source::Nobody { 0 } else { times };
  assert_eq!((events.dropped(), events.errors(), events.source()), (times, errors, source));
}

fn log_twice(events: &mut LogEvents, publisher: Publisher, source: Source) {
  for (times, value) in [(1, Value::Frail), (2, Value::Endless)] {
    events.log(publisher, value);
    assert_dropped(events, times, source);
  }
}

#[test]
fn a_logger_on_a_thread_lets_go_of_a_logged_cause() {
  in_a_child_process("a_logger_on_a_thread_lets_go_of_a_logged_cause", Logging::OnThread, |events| {
    for (times, publisher) in [(1, Publisher::Cell), (2, Publisher::Dispatcher), (3, Publisher::Log)] {
      events.log(publisher, Value::Endless);
      assert_dropped(events, times, Source::Nobody);
    }
    assert_eq!(events.logged(), 3);
  });
}

#[test]
fn a_logger_on_a_thread_tells_of_a_value_in_the_mdc() {
  in_a_child_process("a_logger_on_a_thread_tells_of_a_value_in_the_mdc", Logging::OnThread, |events| {
    events.log(Publisher::Log, Value::InContext);
    assert_dropped(events, 1, Source::OfLogger);
  });
}

#[test]
fn a_stopped_logger_prints_the_event_behind_one_that_panics() {
  in_a_child_process("a_stopped_logger_prints_the_event_behind_one_that_panics", Logging::OnThread, |events| {
    events.end_logger(Publisher::Log, Value::InContext);
    assert_dropped(events, 2, Source::Nobody);
    assert_eq!((events.logged(), events.printed()), (0, 2), "the events were still in the mailbox");
  });
}

#[test]
fn a_cell_drops_the_event_that_a_logger_on_its_thread_has_handled() {
  in_a_child_process("a_cell_drops_the_event_that_a_logger_on_its_thread_has_handled", Logging::OnCaller, |events| {
    log_twice(events, Publisher::Cell, Source::OfPublisher);
    assert_eq!(events.logged(), 2);
  });
}

#[test]
fn a_cell_drops_the_event_that_nobody_listens_to() {
  in_a_child_process("a_cell_drops_the_event_that_nobody_listens_to", Logging::NoLogger, |events| {
    log_twice(events, Publisher::Cell, Source::OfPublisher);
  });
}

#[test]
fn a_dispatcher_drops_the_event_of_a_failed_task() {
  in_a_child_process("a_dispatcher_drops_the_event_of_a_failed_task", Logging::NoLogger, |events| {
    log_twice(events, Publisher::Dispatcher, Source::Nobody);
  });
}

#[test]
fn an_actor_does_not_fail_with_the_event_that_it_has_logged() {
  in_a_child_process("an_actor_does_not_fail_with_the_event_that_it_has_logged", Logging::NoLogger, |events| {
    log_twice(events, Publisher::Log, Source::Nobody);
  });
}

/// What the log events have shown so far.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  logged: usize,
  dropped: usize,
  errors: usize,
  source: Source,
  printed: usize,
  decisions: usize,
  others_run: bool,
}

impl Observed {
  fn before_the_start() -> Self {
    Self { logged: 0, dropped: 0, errors: 0, source: Source::Nobody, printed: 0, decisions: 0, others_run: true }
  }

  fn of(events: &LogEvents) -> Self {
    Self {
      logged: events.logged(),
      dropped: events.dropped(),
      errors: events.errors(),
      source: events.source(),
      printed: events.printed(),
      decisions: events.decisions(),
      others_run: events.others_run(),
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("logged", self.logged.to_string()),
      ("dropped", self.dropped.to_string()),
      ("errors", self.errors.to_string()),
      ("source", format!("{:?}", self.source)),
      ("printed", self.printed.to_string()),
      ("decisions", self.decisions.to_string()),
      ("othersRun", self.others_run.to_string()),
    ]
  }
}

/// What the walk lets the system do.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Act {
  Log(Publisher, Value),
  EndLogger(Publisher, Value),
}

/// Every act of the walks, with who listened before it.
type Acts = BTreeSet<(Act, Logging)>;

struct LoggingDriver {
  live: Option<LogEvents>,
  listening: Logging,
  trail: Rc<RefCell<Trail>>,
  acts: Rc<RefCell<Acts>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl LoggingDriver {
  fn start(&mut self, logging: Logging) {
    self.live = Some(LogEvents::start(logging, FatalErrorSettings::new(false)));
    self.listening = logging;
  }

  fn act(&mut self, act: Act) {
    self.acts.borrow_mut().insert((act, self.listening));
    let events = self.live.as_mut().expect("the walk has started the system");
    match act {
      | Act::Log(publisher, value) => events.log(publisher, value),
      | Act::EndLogger(publisher, value) => {
        events.end_logger(publisher, value);
        self.listening = Logging::NoLogger;
      },
    }
  }
}

/// Returns what a broken model calls for in its mutant.
fn act_of_mutant(action: &str) -> Option<Act> {
  Some(match action {
    | "mutantLoggerEscapes" | "mutantLoggerIsSilent" => Act::Log(Publisher::Log, Value::InContext),
    | "mutantCellEscapes" | "mutantCellEscapesBehindLogger" => Act::Log(Publisher::Cell, Value::Frail),
    | "mutantPayloadReturns" => Act::Log(Publisher::Cell, Value::Endless),
    | "mutantDispatcherEscapes" | "mutantPublisherTells" => Act::Log(Publisher::Dispatcher, Value::Frail),
    | "mutantLogFailsActor" => Act::Log(Publisher::Log, Value::Frail),
    | "mutantQueueKeepsRest" => Act::EndLogger(Publisher::Log, Value::InContext),
    | _ => return None,
  })
}

impl ReplayDriver for LoggingDriver {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => self.live = None,
      | "start" => self.start(pick(step, "logging")?),
      | "startWithoutLogger" => self.start(Logging::NoLogger),
      | "startOnCaller" => self.start(Logging::OnCaller),
      | "startOnThread" => self.start(Logging::OnThread),
      | "logValue" => self.act(Act::Log(pick(step, "publisher")?, pick(step, "value")?)),
      | "endLogger" => self.act(Act::EndLogger(pick(step, "publisher")?, pick(step, "value")?)),
      | mutant => {
        let act = act_of_mutant(mutant).ok_or_else(|| io::Error::other(format!("unexpected action `{mutant}`")))?;
        self.act(act);
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for LoggingDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<LoggingDriver> for Compared<Observed> {
  fn from_driver(driver: &LoggingDriver) -> QuintResult<Self> {
    let observed = driver.live.as_ref().map_or_else(Observed::before_the_start, Observed::of);
    Ok(Self::observed(observed, &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, Acts) {
  let (trail, acts) = (Rc::default(), Rc::default());
  let driver =
    LoggingDriver { live: None, listening: Logging::NoLogger, trail: Rc::clone(&trail), acts: Rc::clone(&acts) };
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_string(),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let (_, differences) = trail.borrow().outcome();
  let acts = acts.borrow().clone();
  (differences, acts)
}

fn matches_the_spec(mode: ReplayMode) {
  let (differences, acts) = replay(mode, "step", WALKS);
  assert_eq!(differences, Differences::new(), "the drops of log events follow {MAIN}.qnt");
  for publisher in [Publisher::Cell, Publisher::Dispatcher, Publisher::Log] {
    for value in [Value::Frail, Value::Endless] {
      for listening in [Logging::NoLogger, Logging::OnCaller] {
        let act = Act::Log(publisher, value);
        assert!(acts.contains(&(act, listening)), "walks take {act:?} with {listening:?}");
      }
      assert_taken_on_a_thread(&acts, publisher, value);
    }
  }
  assert_taken_on_a_thread(&acts, Publisher::Log, Value::InContext);
}

/// Checks that walks give `value` to a logger on a thread of its own, and leave it to one that stops.
fn assert_taken_on_a_thread(acts: &Acts, publisher: Publisher, value: Value) {
  for act in [Act::Log(publisher, value), Act::EndLogger(publisher, value)] {
    assert!(acts.contains(&(act, Logging::OnThread)), "walks take {act:?}");
  }
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

const SYSTEM_ENDS: ExpectedDiff = ("othersRun", "false", "true");
/// The logger tells nobody of the drop.
const LOGGER_IS_SILENT: [ExpectedDiff; 2] = [("errors", "0", "1"), ("source", "Nobody", "OfLogger")];
/// A panic leaves the cell, before the cell tells of it.
const CELL_ENDS: [ExpectedDiff; 3] = [("errors", "0", "1"), ("source", "Nobody", "OfPublisher"), SYSTEM_ENDS];

fn rejects_each_mutant(mode: ReplayMode) {
  let cases: [(&str, &[ExpectedDiff]); 9] = [
    ("LoggerEscapes", &[LOGGER_IS_SILENT[0], LOGGER_IS_SILENT[1], SYSTEM_ENDS]),
    ("LoggerIsSilent", &LOGGER_IS_SILENT),
    ("PayloadReturns", &[("errors", "2", "1")]),
    ("CellEscapes", &CELL_ENDS),
    ("CellEscapesBehindLogger", &CELL_ENDS),
    ("DispatcherEscapes", &[SYSTEM_ENDS]),
    ("QueueKeepsRest", &[("printed", "1", "2")]),
    ("LogFailsActor", &[("decisions", "1", "0")]),
    ("PublisherTells", &[("errors", "1", "0"), ("source", "OfPublisher", "Nobody")]),
  ];
  for (mutant, expected) in cases {
    let (differences, _) = replay(mode, &format!("mutantStep{mutant}"), MUTANT_WALKS);
    assert_eq!(differences, differences_after(&format!("mutant{mutant}"), expected), "walks with mutant{mutant}");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn logged_event_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn logged_event_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn logged_event_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn logged_event_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
