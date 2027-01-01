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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A log handler that panics at the report of a failure (#3991).
//!
//! The cell of the receiver catches what a send throws and reports it
//! (`actor/dungeon/Dispatch.scala:136-148,172-179`). That report only has a `finally`
//! (`dispatch/AbstractDispatcher.scala:91-102`), so what the handler throws there reaches the
//! sender. Pekko has no test of its own for it.
//!
//! Also replays `../kernel/specs/boundary/failure_report_boundary.qnt` against real systems, whose
//! tasks the test runs itself, and against systems that run on threads of their own.

mod support {
  mod failing_platform;
  mod replay_trail;
  mod reported_failure;
  pub(super) use failing_platform::Host;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use reported_failure::{Handler, Raised, Source, Stage, Thrown};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_actor_kernel::kernel::actor::logging::Error;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Handler, Host, Raised, Source, Stage, Thrown, Trail};

const SPEC: &str = "../kernel/specs/boundary/failure_report_boundary.qnt";
const MAIN: &str = "failure_report_boundary";
const SEED: &str = "0x3991";
const WALKS: (usize, usize) = (300, 3);
const MUTANT_WALKS: (usize, usize) = (20, 2);
const SOURCES: [Source; 15] = [
  Source::OutsideSend,
  Source::RefusedSend,
  Source::FailedCheck,
  Source::ActorSend,
  Source::OwnNotice,
  Source::FailedNotice,
  Source::TimedSend,
  Source::UnkeptNotice,
  Source::HeldSend,
  Source::RefusedStart,
  Source::RefusedHandOn,
  Source::LeftMessage,
  Source::FailedTask,
  Source::TypedEvent,
  Source::UncaughtError,
];

/// What fails, what the log handler does at the report, and what the drop of the thrown value does.
type Case = (Source, Handler, Thrown);

/// The log of a `Terminate` that could not go to the dead letters (`dispatch/Mailbox.scala:338-344`).
const LEFT_BEHIND: &str = "error while enqueuing Terminate() to deadLetters: null";

/// What the guardian fails with when the executor refuses the start of its child.
const REFUSAL: &str = "registerForExecution was rejected twice!";

/// What the guardian fails with.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Guardian {
  Unharmed,
  FailsByRefusal,
  FailsByHandler,
}

fn guardian_of(stage: &Stage) -> Guardian {
  match stage.guardian_failures().as_slice() {
    | [] => Guardian::Unharmed,
    | [Some(text)] if text == REFUSAL => Guardian::FailsByRefusal,
    | [None] => Guardian::FailsByHandler,
    | failures => panic!("the guardian fails at most once, and not with {failures:?}"),
  }
}

/// Lets `source` fail once, and checks that it is reported once.
fn fail_at((source, handler, thrown): Case) -> Stage {
  let mut stage = Stage::start(source, handler, thrown);
  stage.fail();
  assert_eq!(stage.reports(), 1, "{source:?}: the failure is reported once");
  stage
}

/// Checks that the actor of `stage` was started `starts` times, and that it and the others go on.
fn assert_goes_on(mut stage: Stage, starts: usize) {
  stage.go_on();
  assert_eq!((stage.starts(), stage.stops()), (starts, starts - 1), "the starts and the stops of the actor");
  assert_eq!((stage.next_handled(), stage.others_handled()), (1, 1), "both actors take the next message");
}

#[test]
fn the_panic_of_the_handler_reaches_the_sender_and_the_receiver_goes_on() {
  let mut stage = fail_at((Source::OutsideSend, Handler::Panics, Thrown::Quiet));
  assert_eq!(stage.raised(), Raised::ByHandler);
  // The guard of the report is free again.
  stage.fail();
  assert_eq!((stage.raised(), stage.reports()), (Raised::ByHandler, 2), "the next failure is reported as well");
  assert_goes_on(stage, 1);
}

#[test]
fn the_panic_of_the_handler_reaches_the_sender_when_the_failure_panics_in_its_drop() {
  let stage = fail_at((Source::OutsideSend, Handler::Panics, Thrown::PanicsInDrop));
  assert_eq!((stage.raised(), stage.dropped()), (Raised::ByHandler, 1));
  assert_goes_on(stage, 1);
}

#[test]
fn a_failure_that_panics_in_its_drop_does_not_reach_the_sender() {
  let stage = fail_at((Source::OutsideSend, Handler::Returns, Thrown::PanicsInDrop));
  assert_eq!((stage.raised(), stage.dropped()), (Raised::NoPanic, 1));
  assert_goes_on(stage, 1);
}

#[test]
fn the_panic_of_a_subscriber_reaches_the_sender() {
  let mut stage = Stage::start(Source::OutsideSend, Handler::Returns, Thrown::Quiet);
  stage.subscribe_handler(EventClass::of::<Error>(), Handler::Panics);
  stage.fail();
  assert_eq!((stage.raised(), stage.reports()), (Raised::ByHandler, 1));
}

// The publication tells the subscriber the event (`event/EventStream.scala:51-54`), here in the form
// that a typed actor reads.
#[test]
fn the_panic_of_the_handler_at_an_event_for_a_typed_actor_is_no_second_failure() {
  for thrown in [Thrown::Quiet, Thrown::PanicsInDrop] {
    let stage = fail_at((Source::TypedEvent, Handler::Panics, thrown));
    assert_eq!((stage.raised(), stage.dropped()), (Raised::ByHandler, 1));
    assert_goes_on(stage, 1);
  }
}

// The making of that form stands in the send.
#[test]
fn the_panic_of_the_handler_at_the_form_of_an_event_for_a_typed_actor_reaches_the_publisher() {
  for thrown in [Thrown::Quiet, Thrown::PanicsInDrop] {
    let mut stage = Stage::start(Source::OutsideSend, Handler::Panics, thrown);
    stage.fail_at_event_for_typed_actor();
    assert_eq!((stage.raised(), stage.reports(), stage.dropped()), (Raised::ByHandler, 1, 1));
    assert_goes_on(stage, 1);
  }
}

#[test]
fn the_panic_of_the_handler_is_no_second_failed_send() {
  let refused = fail_at((Source::RefusedSend, Handler::Panics, Thrown::Quiet));
  assert_eq!((refused.raised(), refused.dropped()), (Raised::ByHandler, 1));
  assert_eq!(fail_at((Source::FailedCheck, Handler::Panics, Thrown::Quiet)).raised(), Raised::ByHandler);
}

// Two panics at once would end the process.
#[test]
fn the_failure_of_a_refused_send_may_panic_in_its_drop_as_well() {
  let refused = fail_at((Source::RefusedSend, Handler::Panics, Thrown::PanicsInDrop));
  assert_eq!((refused.raised(), refused.dropped()), (Raised::ByHandler, 1));
}

// The panic comes out of `tell` in `receive` (`actor/ActorCell.scala:579-581`).
#[test]
fn the_panic_of_the_handler_fails_the_actor_that_sends() {
  assert_goes_on(fail_at((Source::ActorSend, Handler::Panics, Thrown::Quiet)), 2);
}

// The watcher sends itself the `Terminated` while it handles a system message
// (`actor/dungeon/DeathWatch.scala:100-116`, `actor/ActorCell.scala:541-544`).
#[test]
fn the_panic_of_the_handler_fails_the_watcher_that_cannot_be_told() {
  assert_goes_on(fail_at((Source::OwnNotice, Handler::Panics, Thrown::Quiet)), 2);
}

// The pool sends on what it has held as a part of its start, and what is behind the failure is lost
// (`actor/RepointableActorRef.scala:112-133,224-250`). The guardian fails, and the system ends.
#[test]
fn the_panic_of_the_handler_at_the_start_of_a_pool_fails_its_parent() {
  let mut stage = Stage::start(Source::HeldSend, Handler::Panics, Thrown::PanicsInDrop);
  stage.fail_behind_start_of_pool();
  assert_eq!((stage.raised(), stage.reports(), stage.dropped()), (Raised::NoPanic, 1, 1));
  assert_eq!((stage.starts(), stage.stops(), stage.next_handled()), (1, 1, 0));

  let mut stage = Stage::start(Source::HeldSend, Handler::Returns, Thrown::PanicsInDrop);
  stage.fail_behind_start_of_pool();
  assert_eq!((stage.raised(), stage.reports(), stage.dropped()), (Raised::NoPanic, 1, 1));
  assert_eq!((stage.starts(), stage.stops(), stage.next_handled()), (1, 0, 1), "the pool goes on");
}

// `cell.start()` comes before `replaceWith` (`actor/RepointableActorRef.scala:112-133`). So nothing
// that was held has been sent when the executor refuses the start, and nothing is reported.
#[test]
fn a_refused_start_reports_nothing_that_was_held() {
  for handler in [Handler::Returns, Handler::Panics] {
    let mut stage = Stage::start(Source::RefusedStart, handler, Thrown::PanicsInDrop);
    stage.fail();
    assert_eq!((stage.reports(), stage.starts()), (0, 0));
    assert_eq!(guardian_of(&stage), Guardian::FailsByRefusal);

    let mut stage = Stage::start(Source::RefusedStart, handler, Thrown::PanicsInDrop);
    stage.fail_before_refused_start_of_pool();
    assert_eq!((stage.reports(), stage.starts()), (0, 1), "only the routee has started");
    assert_eq!(guardian_of(&stage), Guardian::FailsByRefusal);
  }
}

// `replaceWith` leaves its loop (`actor/RepointableActorRef.scala:224-250`), although the executor would
// take the run for the next message. The guardian or another actor makes the pool.
#[test]
fn a_pool_sends_nothing_on_behind_the_panic_of_the_handler() {
  for is_attached in [true, false] {
    for (handler, handled) in [(Handler::Returns, 2), (Handler::Panics, 0)] {
      let mut stage = Stage::start(Source::RefusedHandOn, handler, Thrown::PanicsInDrop);
      stage.refuse_first_run_behind_start_of_pool(is_attached);
      let what = format!("{handler:?}, attached: {is_attached}");
      assert_eq!((stage.reports(), stage.held_handled()), (1, handled), "{what}");
      let ends = is_attached && handler == Handler::Panics;
      let guardian = if ends { Guardian::FailsByHandler } else { Guardian::Unharmed };
      assert_eq!(guardian_of(&stage), guardian, "{what}");
    }
  }
}

// The system messages come first, and the messages behind them stand in the same `try`
// (`actor/RepointableActorRef.scala:224-250`).
#[test]
fn nothing_held_is_sent_on_behind_a_system_message_whose_report_panics() {
  for (handler, handled) in [(Handler::Returns, 2), (Handler::Panics, 0)] {
    let mut stage = Stage::start(Source::RefusedHandOn, handler, Thrown::PanicsInDrop);
    stage.refuse_run_for_held_watch();
    assert_eq!((stage.reports(), stage.dropped(), stage.held_handled()), (1, 1, handled), "{handler:?}");
    let guardian = if handler == Handler::Panics { Guardian::FailsByHandler } else { Guardian::Unharmed };
    assert_eq!((stage.raised(), guardian_of(&stage)), (Raised::NoPanic, guardian), "{handler:?}");
  }
}

// `actor/dungeon/FaultHandling.scala:235-245`
#[test]
fn an_actor_whose_parent_cannot_be_told_stops_in_an_emergency() {
  let mut stage = fail_at((Source::FailedNotice, Handler::Panics, Thrown::Quiet));
  stage.go_on();
  assert_eq!((stage.emergencies(), stage.stops()), (1, 1));
  assert_eq!((stage.next_handled(), stage.others_handled()), (0, 1), "only the other actor goes on");
}

// The run logs what it caught, and goes on with the next message (`dispatch/Mailbox.scala:333-345`).
#[test]
fn the_panic_of_the_handler_stays_in_the_run_of_an_actor_that_has_stopped() {
  for (handler, thrown) in [
    (Handler::Returns, Thrown::PanicsInDrop),
    (Handler::Panics, Thrown::Quiet),
    (Handler::Panics, Thrown::PanicsInDrop),
  ] {
    let mut stage = Stage::start(Source::LeftMessage, handler, thrown);
    stage.stop_subject(3);
    let logged = vec![String::from(LEFT_BEHIND); if handler == Handler::Panics { 2 } else { 0 }];
    assert_eq!((stage.reports(), stage.dropped(), stage.left_behind()), (2, 2, logged), "both messages are left");
    stage.go_on();
    assert_eq!((stage.starts(), stage.stops()), (1, 1));
    assert_eq!((stage.next_handled(), stage.others_handled()), (0, 1), "only the other actor goes on");
  }
}

// What the handler throws at the log of the run leaves the run in Pekko, and the rest of the messages is lost.
#[test]
fn a_handler_that_panics_again_in_the_run_of_an_actor_that_has_stopped_ends_nothing_else() {
  let mut stage = Stage::start(Source::LeftMessage, Handler::Panics, Thrown::PanicsInDrop);
  stage.panic_at_left_behind();
  stage.stop_subject(3);
  assert_eq!((stage.reports(), stage.dropped(), stage.left_behind()), (1, 1, vec![String::from(LEFT_BEHIND)]));
  stage.go_on();
  assert_eq!((stage.stops(), stage.others_handled()), (1, 1), "the other actor goes on");
}

#[test]
fn the_panic_of_the_handler_at_an_uncaught_error_reaches_nobody() {
  let stage = fail_at((Source::UncaughtError, Handler::Panics, Thrown::PanicsInDrop));
  assert_eq!((stage.raised(), stage.dropped()), (Raised::NoPanic, 1));
  assert_goes_on(stage, 1);
}

// `TaskInvocation.run` reports in its `catch` (`dispatch/AbstractDispatcher.scala:58-64`).
#[test]
fn the_panic_of_the_handler_at_a_failed_task_reaches_whoever_runs_it() {
  let stage = fail_at((Source::FailedTask, Handler::Panics, Thrown::Quiet));
  assert_eq!((stage.raised(), stage.dropped()), (Raised::ByHandler, 1));
  assert_goes_on(stage, 1);
}

#[test]
fn the_failure_of_a_task_that_panics_in_its_drop_reaches_nobody() {
  let stage = fail_at((Source::FailedTask, Handler::Returns, Thrown::PanicsInDrop));
  assert_eq!((stage.raised(), stage.dropped()), (Raised::NoPanic, 1));
}

#[test]
fn the_failure_of_a_task_may_panic_in_its_drop_as_well() {
  let stage = fail_at((Source::FailedTask, Handler::Panics, Thrown::PanicsInDrop));
  assert_eq!((stage.raised(), stage.dropped()), (Raised::ByHandler, 1));
}

/// What one system has shown so far.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  reports: usize,
  raised: Raised,
  dropped: usize,
  starts: usize,
  stops: usize,
  emergencies: usize,
  guardian: Guardian,
  held_handled: usize,
  next_handled: usize,
  others_handled: usize,
}

impl Observed {
  fn before_the_start() -> Self {
    Self {
      reports: 0,
      raised: Raised::NoPanic,
      dropped: 0,
      starts: 0,
      stops: 0,
      emergencies: 0,
      guardian: Guardian::Unharmed,
      held_handled: 0,
      next_handled: 0,
      others_handled: 0,
    }
  }

  fn of(stage: &Stage) -> Self {
    Self {
      reports: stage.reports(),
      raised: stage.raised(),
      dropped: stage.dropped(),
      starts: stage.starts(),
      stops: stage.stops(),
      emergencies: stage.emergencies(),
      guardian: guardian_of(stage),
      held_handled: stage.held_handled(),
      next_handled: stage.next_handled(),
      others_handled: stage.others_handled(),
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("reports", self.reports.to_string()),
      ("raised", format!("{:?}", self.raised)),
      ("dropped", self.dropped.to_string()),
      ("starts", self.starts.to_string()),
      ("stops", self.stops.to_string()),
      ("emergencies", self.emergencies.to_string()),
      ("guardian", format!("{:?}", self.guardian)),
      ("heldHandled", self.held_handled.to_string()),
      ("nextHandled", self.next_handled.to_string()),
      ("othersHandled", self.others_handled.to_string()),
    ]
  }
}

struct ReportDriver {
  host: Host,
  /// The case of a broken model, whose walks all start in the same way.
  broken: Option<Case>,
  live: Option<(Stage, Case)>,
  trail: Rc<RefCell<Trail>>,
  /// The cases that the walks went through to their last message.
  followed: Rc<RefCell<BTreeSet<Case>>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReportDriver {
  fn start(&mut self, case: Case) {
    let (source, handler, thrown) = case;
    self.live = Some((Stage::start_on(self.host, source, handler, thrown), case));
  }

  fn stage(&mut self) -> &mut Stage {
    &mut self.live.as_mut().expect("the walk has started a system").0
  }

  fn go_on(&mut self) {
    self.stage().go_on();
    self.followed.borrow_mut().extend(self.live.iter().map(|(_, case)| *case));
  }
}

impl ReplayDriver for ReportDriver {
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
      | "start" => self.start((pick(step, "source")?, pick(step, "handler")?, pick(step, "thrown")?)),
      | "startWith" => self.start(self.broken.expect("only a broken model starts with a fixed case")),
      | "raiseFailure"
      | "mutantSwallowsHandlerPanic"
      | "mutantLeaksDropPanic"
      | "mutantDropReplacesHandlerPanic"
      | "mutantTaskLeaksDropPanic"
      | "mutantKeepsValue"
      | "mutantReportsRefusalTwice"
      | "mutantReportsCheckTwice"
      | "mutantReportsTypedEventTwice"
      | "mutantSparesSendingActor"
      | "mutantNoticeEndsSystem"
      | "mutantSkipsEmergencyStop"
      | "mutantTimerEndsSystem"
      | "mutantHeldActorNeverStarts"
      | "mutantSendsBeforeRefusal"
      | "mutantSendsBehindPanic"
      | "mutantIgnoresUnkeptFailure"
      | "mutantLeavesRunOfStoppedActor"
      | "mutantUncaughtReachesSender" => self.stage().fail(),
      | "goOn" => self.go_on(),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReportDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ReportDriver> for Compared<Observed> {
  fn from_driver(driver: &ReportDriver) -> QuintResult<Self> {
    let observed = driver.live.as_ref().map_or_else(Observed::before_the_start, |(stage, _)| Observed::of(stage));
    Ok(Self::observed(observed, &driver.trail))
  }
}

fn replay(
  (mode, host): (ReplayMode, Host),
  step: &str,
  (samples, steps): (usize, usize),
  broken: Option<Case>,
) -> (Differences, BTreeSet<Case>) {
  let (trail, followed) = (Rc::default(), Rc::default());
  let driver = ReportDriver { host, broken, live: None, trail: Rc::clone(&trail), followed: Rc::clone(&followed) };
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
  let followed = followed.borrow().clone();
  (differences, followed)
}

fn matches_the_spec(mode: ReplayMode, host: Host) {
  let (differences, followed) = replay((mode, host), "step", WALKS, None);
  assert_eq!(differences, Differences::new(), "the report of a failure follows {MAIN}.qnt on {host:?}");
  for source in SOURCES {
    for handler in [Handler::Returns, Handler::Panics] {
      for thrown in [Thrown::Quiet, Thrown::PanicsInDrop] {
        let case = (source, handler, thrown);
        assert!(followed.contains(&case), "walks go through {case:?}");
      }
    }
  }
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

fn rejects_each_mutant(mode: ReplayMode, host: Host) {
  let quiet = |source| (source, Handler::Panics, Thrown::Quiet);
  let mutants: [(&str, Case, &[ExpectedDiff]); 18] = [
    ("SwallowsHandlerPanic", quiet(Source::OutsideSend), &[("raised", "NoPanic", "ByHandler")]),
    (
      "LeaksDropPanic",
      (Source::OutsideSend, Handler::Returns, Thrown::PanicsInDrop),
      &[("raised", "ByFailure", "NoPanic")],
    ),
    (
      "DropReplacesHandlerPanic",
      (Source::OutsideSend, Handler::Panics, Thrown::PanicsInDrop),
      &[("raised", "ByFailure", "ByHandler")],
    ),
    (
      "TaskLeaksDropPanic",
      (Source::FailedTask, Handler::Returns, Thrown::PanicsInDrop),
      &[("raised", "ByFailure", "NoPanic")],
    ),
    ("KeepsValue", (Source::UncaughtError, Handler::Returns, Thrown::Quiet), &[("dropped", "0", "1")]),
    ("ReportsRefusalTwice", quiet(Source::RefusedSend), &[("reports", "2", "1")]),
    ("ReportsCheckTwice", quiet(Source::FailedCheck), &[("reports", "2", "1")]),
    ("ReportsTypedEventTwice", quiet(Source::TypedEvent), &[("reports", "2", "1")]),
    ("SparesSendingActor", quiet(Source::ActorSend), &[("starts", "1", "2"), ("stops", "0", "1")]),
    ("NoticeEndsSystem", quiet(Source::OwnNotice), &[("starts", "1", "2")]),
    ("SkipsEmergencyStop", quiet(Source::FailedNotice), &[("stops", "0", "1"), ("emergencies", "0", "1")]),
    ("TimerEndsSystem", quiet(Source::TimedSend), &[("stops", "1", "0")]),
    ("HeldActorNeverStarts", quiet(Source::HeldSend), &[("starts", "0", "1"), ("stops", "0", "1")]),
    (
      "SendsBeforeRefusal",
      quiet(Source::RefusedStart),
      &[("reports", "1", "0"), ("guardian", "FailsByHandler", "FailsByRefusal")],
    ),
    ("SendsBehindPanic", quiet(Source::RefusedHandOn), &[("heldHandled", "2", "0")]),
    ("IgnoresUnkeptFailure", quiet(Source::UnkeptNotice), &[("starts", "1", "2"), ("stops", "0", "1")]),
    ("LeavesRunOfStoppedActor", quiet(Source::LeftMessage), &[("raised", "ByHandler", "NoPanic")]),
    ("UncaughtReachesSender", quiet(Source::UncaughtError), &[("raised", "ByHandler", "NoPanic")]),
  ];
  for (mutant, case, expected) in mutants {
    let (differences, _) = replay((mode, host), &format!("mutantStep{mutant}"), MUTANT_WALKS, Some(case));
    assert_eq!(
      differences,
      differences_after(&format!("mutant{mutant}"), expected),
      "walks with mutant{mutant} on {host:?}"
    );
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

const HOSTS: [Host; 2] = [Host::Test, Host::Threads];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn failure_report_matches_quint_spec() {
  HOSTS.into_iter().for_each(|host| matches_the_spec(mode(), host));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn failure_report_rejects_each_mutant() {
  HOSTS.into_iter().for_each(|host| rejects_each_mutant(mode(), host));
}

#[test]
fn failure_report_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache, Host::Test);
}

#[test]
fn failure_report_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache, Host::Test);
}

#[test]
fn failure_report_matches_the_cached_walks_on_threads() {
  matches_the_spec(ReplayMode::Cache, Host::Threads);
}

#[test]
fn failure_report_rejects_the_cached_mutants_on_threads() {
  rejects_each_mutant(ReplayMode::Cache, Host::Threads);
}
