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

//! The drops of messages that an actor has handled, or was resumed after (#3907).
//!
//! A panic that nobody catches ends the process, so each regression test runs its case in a child
//! process with the default settings of a system. Also replays
//! `../kernel/specs/boundary/handled_message_drop_boundary.qnt` against real systems.

mod support {
  mod handled_messages;
  mod replay_trail;
  pub(super) use handled_messages::{Failing, Handling, Place};
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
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

use support::{differences_after, Compared, Differences, Failing, Fields, Handling, Place, Trail};

const SPEC: &str = "../kernel/specs/boundary/handled_message_drop_boundary.qnt";
const MAIN: &str = "handled_message_drop_boundary";
const SEED: &str = "0x3907";
const WALKS: (usize, usize) = (60, 8);
const MUTANT_WALKS: (usize, usize) = (160, 3);
const PLACES: [Place; 3] = [Place::Told, Place::Selected, Place::Failed];

const IN_CHILD: &str = "FRAKTOR_HANDLED_MESSAGE_DROP_CHILD";

/// Runs `case` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, case: fn(&mut Handling)) {
  if env::var_os(IN_CHILD).is_some() {
    let mut handling = Handling::start(FatalErrorSettings::default());
    case(&mut handling);
    assert!(handling.others_run(), "the system goes on");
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

fn assert_goes_on(handling: &Handling) {
  handling.ping();
  assert_eq!(handling.instances(), 1, "the actor goes on with its state");
}

#[test]
fn a_handled_message_is_dropped_under_the_catcher() {
  in_a_child_process("a_handled_message_is_dropped_under_the_catcher", |handling| {
    for times in 1..=2 {
      handling.handle(Place::Told);
      assert_eq!(
        (handling.handled(), handling.dropped(Place::Told), handling.errors(Place::Told)),
        (times, times, times)
      );
    }
    assert_eq!(handling.decisions(), 0, "the drop is no failure of the actor");
    assert_goes_on(handling);
  });
}

#[test]
fn a_selected_message_is_dropped_under_the_catcher() {
  in_a_child_process("a_selected_message_is_dropped_under_the_catcher", |handling| {
    handling.handle(Place::Selected);
    assert_eq!((handling.handled(), handling.dropped(Place::Selected), handling.errors(Place::Selected)), (1, 1, 1));
    assert_eq!(handling.decisions(), 0, "the drop is no failure of the actor");
    assert_goes_on(handling);
  });
}

#[test]
fn an_identifier_is_dropped_under_the_catcher() {
  in_a_child_process("an_identifier_is_dropped_under_the_catcher", |handling| {
    handling.identify();
    assert_eq!(handling.decisions(), 0, "the drop is no failure of the actor");
    assert_goes_on(handling);
  });
}

#[test]
fn the_failed_message_of_a_resumed_actor_is_dropped_under_the_catcher() {
  in_a_child_process("the_failed_message_of_a_resumed_actor_is_dropped_under_the_catcher", |handling| {
    for (times, failing) in [(1, Failing::Returned), (2, Failing::Panicked)] {
      handling.fail(failing);
      assert_eq!(handling.dropped(Place::Failed), times - 1, "the actor keeps the message until the next one");
      handling.ping();
      assert_eq!((handling.dropped(Place::Failed), handling.errors(Place::Failed)), (times, times));
      assert_eq!(handling.decisions(), times, "only the handling is a failure of the actor");
    }
    assert_goes_on(handling);
  });
}

#[test]
fn a_failed_message_that_the_failure_of_a_child_replaces_is_dropped_under_the_catcher() {
  in_a_child_process(
    "a_failed_message_that_the_failure_of_a_child_replaces_is_dropped_under_the_catcher",
    |handling| {
      handling.fail(Failing::Returned);
      handling.fail_child();
      assert_eq!((handling.dropped(Place::Failed), handling.errors(Place::Failed)), (1, 1));
      assert_eq!((handling.decisions(), handling.child_decisions()), (1, 1), "each handling is one failure");
      assert_goes_on(handling);
    },
  );
}

#[test]
fn the_error_of_a_resumed_actor_is_dropped_under_the_catcher() {
  in_a_child_process("the_error_of_a_resumed_actor_is_dropped_under_the_catcher", |handling| {
    handling.fail_with_error();
    assert_eq!(handling.decisions(), 1, "only the handling is a failure of the actor");
    assert_goes_on(handling);
  });
}

#[test]
fn the_error_of_an_actor_that_the_guardian_resumes_is_dropped_under_the_catcher() {
  in_a_child_process("the_error_of_an_actor_that_the_guardian_resumes_is_dropped_under_the_catcher", |handling| {
    handling.fail_under_the_guardian(20);
  });
}

#[test]
fn an_error_that_nobody_decides_on_is_dropped_under_the_catcher() {
  in_a_child_process("an_error_that_nobody_decides_on_is_dropped_under_the_catcher", |handling| {
    handling.fail_with_error_behind_the_stop();
    assert_eq!(handling.decisions(), 0, "the actor stops as it has asked");
  });
}

#[test]
fn a_selection_of_a_timer_that_fails_the_actor_is_dropped_under_the_catcher() {
  in_a_child_process("a_selection_of_a_timer_that_fails_the_actor_is_dropped_under_the_catcher", |handling| {
    handling.fail_with_a_selection_of_a_timer();
    assert_eq!(handling.decisions(), 1, "only the selection is a failure of the actor");
    assert_goes_on(handling);
  });
}

/// What the messages of the actor have shown so far.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  handled: usize,
  answers: usize,
  dropped: BTreeMap<Place, usize>,
  errors: BTreeMap<Place, usize>,
  decisions: usize,
  child_decisions: usize,
  instances: usize,
  others_run: bool,
}

impl Observed {
  fn before_the_start() -> Self {
    let none = BTreeMap::from(PLACES.map(|place| (place, 0)));
    Self {
      handled: 0,
      answers: 0,
      dropped: none.clone(),
      errors: none,
      decisions: 0,
      child_decisions: 0,
      instances: 0,
      others_run: true,
    }
  }

  fn of(handling: &Handling) -> Self {
    Self {
      handled: handling.handled(),
      answers: handling.answers(),
      dropped: BTreeMap::from(PLACES.map(|place| (place, handling.dropped(place)))),
      errors: BTreeMap::from(PLACES.map(|place| (place, handling.errors(place)))),
      decisions: handling.decisions(),
      child_decisions: handling.child_decisions(),
      instances: handling.instances(),
      others_run: handling.others_run(),
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let of = |counts: &BTreeMap<Place, usize>, place| counts[&place].to_string();
    vec![
      ("handled", self.handled.to_string()),
      ("answers", self.answers.to_string()),
      ("droppedTold", of(&self.dropped, Place::Told)),
      ("droppedSelected", of(&self.dropped, Place::Selected)),
      ("droppedFailed", of(&self.dropped, Place::Failed)),
      ("errorsTold", of(&self.errors, Place::Told)),
      ("errorsSelected", of(&self.errors, Place::Selected)),
      ("errorsFailed", of(&self.errors, Place::Failed)),
      ("decisions", self.decisions.to_string()),
      ("childDecisions", self.child_decisions.to_string()),
      ("instances", self.instances.to_string()),
      ("othersRun", self.others_run.to_string()),
    ]
  }
}

/// What the actor does with a message.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Act {
  Handle(Place),
  Answer,
  Fail(Failing),
  FailChild,
}

impl Act {
  const ALL: [Self; 6] = [
    Self::Handle(Place::Told),
    Self::Handle(Place::Selected),
    Self::Answer,
    Self::Fail(Failing::Returned),
    Self::Fail(Failing::Panicked),
    Self::FailChild,
  ];
}

/// Every act of the walks, with whether the actor kept a failed message before it.
type Acts = BTreeSet<(Act, bool)>;

struct HandlingDriver {
  live: Option<Handling>,
  keeps_failed: bool,
  trail: Rc<RefCell<Trail>>,
  acts: Rc<RefCell<Acts>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl HandlingDriver {
  fn act(&mut self, act: Act) {
    let handling = self.live.as_ref().expect("the walk has started the actor");
    match act {
      | Act::Handle(place) => handling.handle(place),
      | Act::Answer => handling.ping(),
      | Act::Fail(failing) => handling.fail(failing),
      | Act::FailChild => handling.fail_child(),
    }
    self.acts.borrow_mut().insert((act, self.keeps_failed));
    self.keeps_failed = matches!(act, Act::Fail(_));
  }
}

impl ReplayDriver for HandlingDriver {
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
      | "init" => {
        self.live = None;
        self.keeps_failed = false;
      },
      | "start" => self.live = Some(Handling::start(FatalErrorSettings::new(false))),
      | "handle" => self.act(Act::Handle(pick(step, "place")?)),
      | "answer" | "mutantResumedEscapes" | "mutantFailedMessageStays" => self.act(Act::Answer),
      | "failReceive" => self.act(Act::Fail(pick(step, "failing")?)),
      | "failChild" | "mutantReplacedEscapes" => self.act(Act::FailChild),
      | "mutantHandledEscapes" | "mutantDropFailsActor" | "mutantDropIsSilent" => self.act(Act::Handle(Place::Told)),
      | "mutantSelectedEscapes" => self.act(Act::Handle(Place::Selected)),
      | "mutantPanicPassesForDrop" => self.act(Act::Fail(Failing::Panicked)),
      | "mutantRest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for HandlingDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<HandlingDriver> for Compared<Observed> {
  fn from_driver(driver: &HandlingDriver) -> QuintResult<Self> {
    let observed = driver.live.as_ref().map_or_else(Observed::before_the_start, Observed::of);
    Ok(Self::observed(observed, &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, Acts) {
  let (trail, acts) = (Rc::default(), Rc::default());
  let driver = HandlingDriver { live: None, keeps_failed: false, trail: Rc::clone(&trail), acts: Rc::clone(&acts) };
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
  assert_eq!(differences, Differences::new(), "the drops of messages follow {MAIN}.qnt");
  for (act, keeps_failed) in Act::ALL.into_iter().flat_map(|act| [(act, false), (act, true)]) {
    assert!(acts.contains(&(act, keeps_failed)), "walks take {act:?} with a failed message kept: {keeps_failed}");
  }
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

fn rejects_each_mutant(mode: ReplayMode) {
  let mutants: [(&str, &[ExpectedDiff]); 8] = [
    ("HandledEscapes", &[("errorsTold", "0", "1"), ("othersRun", "false", "true")]),
    ("SelectedEscapes", &[("errorsSelected", "0", "1"), ("othersRun", "false", "true")]),
    ("ResumedEscapes", &[("answers", "0", "1"), ("errorsFailed", "0", "1"), ("othersRun", "false", "true")]),
    ("ReplacedEscapes", &[("errorsFailed", "0", "1"), ("childDecisions", "0", "1"), ("othersRun", "false", "true")]),
    ("DropFailsActor", &[("decisions", "1", "0")]),
    ("DropIsSilent", &[("errorsTold", "0", "1")]),
    ("PanicPassesForDrop", &[("droppedFailed", "1", "0"), ("errorsFailed", "1", "0"), ("decisions", "0", "1")]),
    ("FailedMessageStays", &[("droppedFailed", "0", "1"), ("errorsFailed", "0", "1")]),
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
fn handled_message_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn handled_message_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn handled_message_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn handled_message_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
