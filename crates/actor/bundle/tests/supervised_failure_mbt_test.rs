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

//! A log handler that panics at the log event of a supervised failure, and a failure whose `Drop`
//! panics (#4013). Neither costs an actor more than the failure itself.
//!
//! Two panics at once end the process, and so does one that leaves the run of the system. So every
//! failure is supervised in a child process.
//!
//! Also replays `../kernel/specs/boundary/supervised_failure_boundary.qnt` against real systems.

mod support {
  mod replay_trail;
  mod supervised_failures;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use supervised_failures::{supervise, supervise_on_threads, Case, End, Handler, Raise, Scene, Shown};
}

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::io::{self, Write};
use std::process::Command;
use std::rc::Rc;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{
  differences_after, supervise, supervise_on_threads, Case, Compared, Differences, End, Fields, Handler, Raise, Scene,
  Shown, Trail,
};

const SPEC: &str = "../kernel/specs/boundary/supervised_failure_boundary.qnt";
const MAIN: &str = "supervised_failure_boundary";
const SEED: &str = "0x4013";
const WALKS: (usize, usize) = (370, 3);
const MUTANT_WALKS: (usize, usize) = (60, 3);
const IN_CHILD: &str = "FRAKTOR_SUPERVISED_FAILURE_CHILD";

/// The test that supervises one failure as a child of the others.
const ONE_FAILURE: &str = "a_child_tells_its_parent_what_a_failure_has_shown";
/// What stands before the result of a child in its output.
const SHOWN: &str = "the failure has shown: ";

/// The status of a process that a fatal error has ended.
const FATAL: i32 = 255;

/// What a failure has shown behind the start of the actors, behind the failure, and behind one more
/// message to each actor.
type Steps = [Shown; 3];

/// Supervises the failure of `case` in a child process. A step that the process did not live to see
/// shows nothing but its end.
fn supervise_in_a_child(case: Case) -> Steps {
  let place = Case::all().iter().position(|other| *other == case).expect("the test knows every failure");
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", ONE_FAILURE, "--nocapture"])
    .env(IN_CHILD, place.to_string())
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  let end = match output.status.code() {
    | None => End::Aborted,
    | Some(FATAL) => End::Exited,
    | Some(_) => {
      assert!(output.status.success(), "{case:?} ended with {}:\n{stdout}\n{stderr}", output.status);
      End::Running
    },
  };
  let mut told = stdout.split(SHOWN).skip(1).filter_map(|rest| rest.lines().next()).map(Shown::parse);
  let steps = [(); 3].map(|()| told.next().unwrap_or(Shown { system: end, ..Shown::NOTHING }));
  assert!(end != End::Running || steps[2] != Shown::NOTHING, "{case:?} has shown too little:\n{stdout}\n{stderr}");
  steps
}

/// What a top-level actor shows that is restarted once.
const RESTARTED: Shown = Shown {
  starts: 2,
  stops: 1,
  received: 1,
  sunk: 1,
  dropped: 1,
  worker_goes_on: true,
  others_go_on: true,
  system: End::Running,
};

impl Shown {
  /// The log hears of each failure, and once more of each one that panics as it drops (#3907).
  const fn with_drops_told(self, drop_panics: bool) -> Self {
    let lines = if drop_panics { self.dropped } else { 0 };
    Self { received: self.received + lines, sunk: self.sunk + lines, ..self }
  }
}

/// Lets an actor fail in `scene`, both ways, and with each combination of `handlers` and `drops`.
/// `expected` is what a failure shows whose drop does not panic.
fn assert_supervised(scene: Scene, handlers: &[Handler], drops: &[bool], expected: Shown) {
  let wrong: Vec<_> = Case::all()
    .into_iter()
    .filter(|case| case.scene == scene && handlers.contains(&case.handler) && drops.contains(&case.drop_panics))
    .map(|case| (case, supervise_in_a_child(case)))
    .filter(|(case, [.., shown])| *shown != expected.with_drops_told(case.drop_panics))
    .collect();
  assert!(wrong.is_empty(), "expected {expected:?}, but got {wrong:#?}");
}

const EVERY_HANDLER: [Handler; 3] = [Handler::Quiet, Handler::Subscriber, Handler::Sink];

#[test]
fn a_child_tells_its_parent_what_a_failure_has_shown() {
  if let Ok(place) = env::var(IN_CHILD) {
    let case = Case::all()[place.parse::<usize>().expect("the place of a failure")];
    return supervise(case, ActorSystemSetup::empty(), |shown| {
      writeln!(io::stdout(), "\n{SHOWN}{shown}").expect("the parent reads the output")
    });
  }
  let case = Case { scene: Scene::TopLevel, raise: Raise::Thrown, handler: Handler::Quiet, drop_panics: false };
  let started = Shown { starts: 1, ..Shown::NOTHING };
  let restarted = Shown { worker_goes_on: false, others_go_on: false, ..RESTARTED };
  assert_eq!(supervise_in_a_child(case), [started, restarted, RESTARTED]);
}

#[test]
fn a_sink_that_panics_does_not_fail_the_supervisor() {
  assert_supervised(Scene::TopLevel, &[Handler::Sink], &[false], RESTARTED);
}

#[test]
fn a_failure_that_panics_as_it_drops_restarts_the_actor_once() {
  assert_supervised(Scene::TopLevel, &[Handler::Quiet], &[true], RESTARTED);
}

#[test]
fn a_panic_of_the_log_and_one_of_the_drop_do_not_end_the_process() {
  assert_supervised(Scene::TopLevel, &[Handler::Subscriber, Handler::Sink], &[true], RESTARTED);
}

/// How often each failure is supervised on threads.
const ROUNDS: usize = 20;

/// The guardian and the restarted actor let go of the failure on two threads, so either one may be
/// the last. The child process runs all of it, and an early end of it fails the test.
#[test]
fn nobody_fails_twice_when_two_threads_let_go_of_the_failure() {
  const NAME: &str = "nobody_fails_twice_when_two_threads_let_go_of_the_failure";
  if env::var_os(IN_CHILD).is_none() {
    let mut child = Command::new(env::current_exe().expect("the path of this test binary"));
    let output = child.args(["--exact", NAME, "--nocapture"]).env(IN_CHILD, "").output();
    let output = output.expect("the test binary runs again");
    let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    assert!(output.status.success(), "the child ended with {}:\n{stdout}\n{stderr}", output.status);
    return assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
  }
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  let expected = Shown { others_go_on: false, ..RESTARTED };
  for case in Case::all().into_iter().filter(|case| case.scene == Scene::TopLevel) {
    for _ in 0..ROUNDS {
      assert_eq!(supervise_on_threads(case, limit), expected.with_drops_told(case.drop_panics), "{case:?}");
    }
  }
}

#[test]
fn a_parent_resumes_its_child() {
  let expected = Shown { starts: 1, stops: 0, ..RESTARTED };
  assert_supervised(Scene::Resumed, &EVERY_HANDLER, &[false, true], expected);
}

#[test]
fn a_parent_restarts_its_child() {
  assert_supervised(Scene::Restarted, &EVERY_HANDLER, &[false, true], RESTARTED);
}

#[test]
fn a_parent_stops_its_child() {
  let expected = Shown { starts: 1, worker_goes_on: false, ..RESTARTED };
  assert_supervised(Scene::Stopped, &EVERY_HANDLER, &[false, true], expected);
}

/// The guardian restarts the parent, which starts another child.
#[test]
fn a_parent_escalates_the_failure_of_its_child() {
  assert_supervised(Scene::Escalated, &EVERY_HANDLER, &[false, true], RESTARTED);
}

/// The guardian logs both failures, and stops the actor for the second one. `clearActorFields` leaves
/// the new instance in place (`ActorCell.scala:737-740`), so its `postStop` runs as well.
#[test]
fn an_actor_fails_again_as_it_restarts() {
  let expected = Shown { stops: 2, received: 2, sunk: 2, dropped: 2, worker_goes_on: false, ..RESTARTED };
  assert_supervised(Scene::RestartFails, &EVERY_HANDLER, &[false, true], expected);
}

impl Fields for Shown {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("starts", self.starts.to_string()),
      ("stops", self.stops.to_string()),
      ("received", self.received.to_string()),
      ("sunk", self.sunk.to_string()),
      ("dropped", self.dropped.to_string()),
      ("workerGoesOn", self.worker_goes_on.to_string()),
      ("othersGoOn", self.others_go_on.to_string()),
      ("system", format!("{:?}", self.system)),
    ]
  }
}

struct FailureDriver {
  case: Option<Case>,
  shown: Shown,
  trail: Rc<RefCell<Trail>>,
  /// What each failure has shown. A walk that asks for one again gets the same.
  seen: Rc<RefCell<BTreeMap<Case, Steps>>>,
}

impl FailureDriver {
  /// Shows the place `step` of the steps of the failure.
  fn show(&mut self, step: usize) {
    let case = self.case.expect("the walk has a failure");
    self.shown = self.seen.borrow_mut().entry(case).or_insert_with(|| supervise_in_a_child(case))[step];
  }
}

impl ReplayDriver for FailureDriver {
  type State = Compared<Shown>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    // A difference behind a step of the model names the failure. The broken steps have names of their own.
    let place = match self.case.filter(|_| matches!(action, "supervise" | "ask")) {
      | Some(case) => format!("{action} {case:?}"),
      | None => action.to_string(),
    };
    if !self.trail.borrow_mut().begin(&place) {
      return Ok(());
    }
    match action {
      | "init" => (self.case, self.shown) = (None, Shown::NOTHING),
      | "startAny" => {
        let failure = step.nondet_pick("failure").ok_or_else(|| io::Error::other("no pick of `failure`"))?;
        self.case = Some(Case::deserialize(failure.clone())?);
        self.show(0);
      },
      | "supervise"
      | "mutantSinkFailsSupervisor"
      | "mutantSinkMissesEvent"
      | "mutantDropFailsActor"
      | "mutantThrownDropEndsSystem"
      | "mutantReturnedDropEndsSystem"
      | "mutantPanicsAbort" => self.show(1),
      | "ask" | "mutantKeptDropEndsSystem" | "mutantFailureStays" => self.show(2),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for FailureDriver {
  type State = Compared<Shown>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<FailureDriver> for Compared<Shown> {
  fn from_driver(driver: &FailureDriver) -> QuintResult<Self> {
    Ok(Self::observed(driver.shown, &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, BTreeMap<Case, Steps>) {
  let (trail, seen) = (Rc::default(), Rc::default());
  let driver = FailureDriver { case: None, shown: Shown::NOTHING, trail: Rc::clone(&trail), seen: Rc::clone(&seen) };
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
  let seen = seen.borrow().clone();
  (differences, seen)
}

fn matches_the_spec(mode: ReplayMode) {
  let (differences, seen) = replay(mode, "step", WALKS);
  assert_eq!(differences, Differences::new(), "the supervision of a failure follows {MAIN}.qnt");
  let every = BTreeSet::from_iter(Case::all());
  assert_eq!(Vec::from_iter(seen.into_keys()), Vec::from_iter(every), "the walks take every failure");
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

fn rejects_each_mutant(mode: ReplayMode) {
  let mutants: [(&str, &[ExpectedDiff]); 8] = [
    ("SinkFailsSupervisor", &[("system", "Exited", "Running")]),
    ("SinkMissesEvent", &[("sunk", "0", "1")]),
    ("DropFailsActor", &[("starts", "3", "2"), ("stops", "2", "1")]),
    ("ThrownDropEndsSystem", &[("system", "Exited", "Running")]),
    ("ReturnedDropEndsSystem", &[("system", "Exited", "Running")]),
    ("KeptDropEndsSystem", &[("system", "Exited", "Running")]),
    ("PanicsAbort", &[("system", "Aborted", "Running")]),
    ("FailureStays", &[("dropped", "0", "1")]),
  ];
  for (mutant, expected) in mutants {
    let (differences, _) = replay(mode, &format!("mutantStep{mutant}"), MUTANT_WALKS);
    assert_eq!(differences, differences_after(&format!("mutant{mutant}"), expected), "walks with mutant{mutant}");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supervised_failure_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supervised_failure_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn supervised_failure_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn supervised_failure_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
