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

//! The drops of messages and errors that an actor is done with (#3907).
//!
//! A panic that nobody catches ends the process, so each regression test runs its case in a child
//! process with the default settings of a system. Also replays
//! `../kernel/specs/boundary/handled_message_drop_boundary.qnt` against real systems.

mod support {
  mod handled_messages;
  mod replay_trail;
  pub(super) use handled_messages::{Cleanup, Failing, Handling, Holder, Hook, Kind, Letter, Source, Supervisor};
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
use serde::de::value::{Error as ValueError, SeqDeserializer};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};
use support::{Cleanup, Failing, Handling, Holder, Hook, Kind, Letter, Source, Supervisor};

const SPEC: &str = "../kernel/specs/boundary/handled_message_drop_boundary.qnt";
const MAIN: &str = "handled_message_drop_boundary";
const SEED: &str = "0x3907";
const WALKS: (usize, usize) = (80, 10);
/// Walks whose steps all end errors that were raised around another one.
const NESTED_WALKS: (usize, usize) = (80, 10);
/// A broken model starts the actor, and then takes its mutant.
const MUTANT_WALKS: (usize, usize) = (1, 2);
/// A broken model of a resumed actor fails it in between, once or twice.
const RESUMED_MUTANT_WALKS: (usize, usize) = (8, 3);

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

/// Checks that `times` values are gone, each with an `Error`, and that `source` told of the last.
fn assert_dropped(handling: &Handling, times: usize, source: Source) {
  assert_eq!((handling.dropped(), handling.errors(), handling.source()), (times, times, source));
}

fn assert_goes_on(handling: &Handling) {
  handling.ping();
  assert_eq!(handling.instances(), 1, "the actor goes on with its state");
}

#[test]
fn a_handled_message_is_dropped_under_the_catcher() {
  in_a_child_process("a_handled_message_is_dropped_under_the_catcher", |handling| {
    for times in 1..=2 {
      handling.handle(Kind::Told);
      assert_dropped(handling, times, Source::Target);
      assert_eq!(handling.handled(), times);
    }
    assert_eq!(handling.decisions(), 0, "the drop is no failure of the actor");
    assert_goes_on(handling);
  });
}

#[test]
fn a_selected_message_is_dropped_under_the_catcher() {
  in_a_child_process("a_selected_message_is_dropped_under_the_catcher", |handling| {
    handling.handle(Kind::Selected);
    assert_dropped(handling, 1, Source::Target);
    assert_eq!((handling.handled(), handling.decisions()), (1, 0), "the drop is no failure of the actor");
    assert_goes_on(handling);
  });
}

#[test]
fn an_identifier_is_dropped_under_the_catcher() {
  in_a_child_process("an_identifier_is_dropped_under_the_catcher", |handling| {
    handling.handle(Kind::Identified);
    assert_dropped(handling, 1, Source::Target);
    assert_eq!(handling.decisions(), 0, "the drop is no failure of the actor");
    assert_goes_on(handling);
  });
}

#[test]
fn the_failed_message_of_a_resumed_actor_is_dropped_under_the_catcher() {
  in_a_child_process("the_failed_message_of_a_resumed_actor_is_dropped_under_the_catcher", |handling| {
    for (times, failing) in [(1, Failing::Returned), (2, Failing::Panicked)] {
      handling.fail(failing);
      assert_eq!(handling.dropped(), times - 1, "the actor keeps the message until the next one");
      handling.ping();
      assert_dropped(handling, times, Source::Target);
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
      assert_dropped(handling, 1, Source::Target);
      assert_eq!((handling.decisions(), handling.child_decisions()), (1, 1), "each handling is one failure");
      assert_goes_on(handling);
    },
  );
}

#[test]
fn a_selection_of_a_timer_that_fails_the_actor_is_dropped_under_the_catcher() {
  in_a_child_process("a_selection_of_a_timer_that_fails_the_actor_is_dropped_under_the_catcher", |handling| {
    handling.fail_by_timer();
    assert_dropped(handling, 1, Source::Target);
    assert_eq!(handling.decisions(), 1, "only the selection is a failure of the actor");
    assert_goes_on(handling);
  });
}

#[test]
fn the_error_of_a_resumed_child_is_dropped_under_the_catcher() {
  in_a_child_process("the_error_of_a_resumed_child_is_dropped_under_the_catcher", |handling| {
    handling.end_error(Holder::ResumedChild);
    assert_dropped(handling, 1, Source::Child);
    assert_eq!((handling.decisions(), handling.resumed()), (1, 1), "only the handling is a failure of the child");
  });
}

#[test]
fn the_error_of_a_failed_start_is_dropped_under_the_catcher() {
  in_a_child_process("the_error_of_a_failed_start_is_dropped_under_the_catcher", |handling| {
    handling.end_error(Holder::UncreatedChild);
    assert_dropped(handling, 1, Source::Child);
    assert_eq!((handling.decisions(), handling.resumed()), (1, 1), "the second start succeeds");
  });
}

#[test]
fn an_error_that_nobody_decides_on_is_dropped_under_the_catcher() {
  in_a_child_process("an_error_that_nobody_decides_on_is_dropped_under_the_catcher", |handling| {
    handling.end_error(Holder::LeavingChild);
    assert_dropped(handling, 1, Source::Child);
    assert_eq!((handling.decisions(), handling.resumed()), (0, 0), "the child stops as it has asked");
  });
}

#[test]
fn an_error_that_the_guardian_has_decided_on_is_dropped_under_the_catcher() {
  in_a_child_process("an_error_that_the_guardian_has_decided_on_is_dropped_under_the_catcher", |handling| {
    handling.end_error(Holder::DecidingGuardian);
    assert_dropped(handling, 1, Source::Guardian);
    assert_eq!(handling.decisions(), 1, "only the handling is a failure of the child");
  });
}

#[test]
fn an_error_of_a_child_that_the_guardian_no_longer_knows_is_dropped_under_the_catcher() {
  in_a_child_process(
    "an_error_of_a_child_that_the_guardian_no_longer_knows_is_dropped_under_the_catcher",
    |handling| {
      handling.end_error(Holder::UnawareGuardian);
      assert_dropped(handling, 1, Source::Guardian);
      assert_eq!(handling.decisions(), 0, "nobody decides on a child that is gone");
    },
  );
}

/// The failure of a failed restart holds the error of the restart, and the ones that led to it. Two
/// panics in one run of the catcher would abort the process.
#[test]
fn the_errors_of_failed_restarts_are_dropped_one_by_one_by_the_guardian() {
  in_a_child_process("the_errors_of_failed_restarts_are_dropped_one_by_one_by_the_guardian", |handling| {
    handling.fail_restarts(Supervisor::StoppingGuardian, 1);
    assert_dropped(handling, 2, Source::Guardian);
    assert_eq!(handling.decisions(), 1, "no drop is a failure of the child");
  });
}

#[test]
fn the_errors_of_failed_restarts_in_a_row_are_dropped_one_by_one_by_the_guardian() {
  in_a_child_process("the_errors_of_failed_restarts_in_a_row_are_dropped_one_by_one_by_the_guardian", |handling| {
    handling.fail_restarts(Supervisor::StoppingGuardian, 2);
    assert_dropped(handling, 3, Source::Guardian);
    assert_eq!(handling.decisions(), 1, "no drop is a failure of the child");
  });
}

#[test]
fn the_errors_of_failed_restarts_are_dropped_one_by_one_by_the_next_message_of_a_parent() {
  in_a_child_process(
    "the_errors_of_failed_restarts_are_dropped_one_by_one_by_the_next_message_of_a_parent",
    |handling| {
      handling.fail_restarts(Supervisor::StoppingParent, 1);
      assert_dropped(handling, 2, Source::Parent);
      assert_eq!(handling.decisions(), 1, "no drop is a failure of the child");
    },
  );
}

#[test]
fn the_errors_of_failed_restarts_are_dropped_one_by_one_by_a_parent_that_stops() {
  in_a_child_process("the_errors_of_failed_restarts_are_dropped_one_by_one_by_a_parent_that_stops", |handling| {
    handling.stop_keeper(1);
    assert_dropped(handling, 2, Source::Keeper);
    assert_eq!(handling.decisions(), 1, "no drop is a failure of the child");
  });
}

#[test]
fn the_errors_of_failed_restarts_are_dropped_one_by_one_by_a_parent_that_restarts() {
  in_a_child_process("the_errors_of_failed_restarts_are_dropped_one_by_one_by_a_parent_that_restarts", |handling| {
    handling.restart_keeper(2);
    assert_dropped(handling, 3, Source::Keeper);
    assert_eq!(handling.decisions(), 1, "no drop is a failure of the child");
  });
}

#[test]
fn the_error_of_a_restarted_child_is_dropped_under_the_catcher() {
  in_a_child_process("the_error_of_a_restarted_child_is_dropped_under_the_catcher", |handling| {
    handling.recover_child(0);
    assert_dropped(handling, 1, Source::Child);
    assert_eq!((handling.decisions(), handling.resumed()), (1, 1), "the restart succeeds");
  });
}

#[test]
fn the_errors_of_failed_restarts_are_dropped_one_by_one_by_the_restarted_child() {
  in_a_child_process("the_errors_of_failed_restarts_are_dropped_one_by_one_by_the_restarted_child", |handling| {
    handling.recover_child(1);
    assert_dropped(handling, 2, Source::Child);
    assert_eq!((handling.decisions(), handling.resumed()), (1, 1), "the second restart succeeds");
  });
}

/// Fails a child with `ActorError::custom(..).with_cause(ActorError::custom(..))`, and lets `cleanup`
/// drop its `values`: once without a log of the failure, and then with `logged` of them.
fn assert_nested(handling: &mut Handling, cleanup: Cleanup, values: usize, source: Source, logged: usize) {
  handling.end_nested(cleanup, false);
  assert_dropped(handling, values, source);
  assert_eq!((handling.decisions(), handling.logged()), (1, 0), "no drop is a failure of the child");
  handling.end_nested(cleanup, true);
  assert_dropped(handling, 2 * values, source);
  assert_eq!((handling.decisions(), handling.logged()), (2, logged), "the supervisor logs the second failure");
}

#[test]
fn an_error_and_its_cause_are_dropped_one_by_one_by_the_guardian() {
  in_a_child_process("an_error_and_its_cause_are_dropped_one_by_one_by_the_guardian", |handling| {
    assert_nested(handling, Cleanup::GuardianDecides, 2, Source::Guardian, 1);
  });
}

#[test]
fn the_errors_of_a_failed_restart_and_their_causes_are_dropped_one_by_one() {
  in_a_child_process("the_errors_of_a_failed_restart_and_their_causes_are_dropped_one_by_one", |handling| {
    assert_nested(handling, Cleanup::RestartFails, 4, Source::Guardian, 2);
  });
}

#[test]
fn an_error_and_its_cause_are_dropped_one_by_one_by_a_parent_that_stops() {
  in_a_child_process("an_error_and_its_cause_are_dropped_one_by_one_by_a_parent_that_stops", |handling| {
    assert_nested(handling, Cleanup::KeeperStops, 2, Source::Keeper, 1);
  });
}

/// The parent fails before it logs the failure of its child.
#[test]
fn an_error_and_its_cause_are_dropped_one_by_one_by_a_parent_that_restarts() {
  in_a_child_process("an_error_and_its_cause_are_dropped_one_by_one_by_a_parent_that_restarts", |handling| {
    assert_nested(handling, Cleanup::KeeperRestarts, 2, Source::Keeper, 0);
  });
}

#[test]
fn an_error_and_its_cause_are_dropped_one_by_one_by_the_restarted_child() {
  in_a_child_process("an_error_and_its_cause_are_dropped_one_by_one_by_the_restarted_child", |handling| {
    assert_nested(handling, Cleanup::ChildRecovers, 2, Source::Child, 1);
    assert_eq!(handling.resumed(), 2, "each restart succeeds");
  });
}

/// The panic of the cause is the first one when the error above it drops without one.
#[test]
fn a_cause_that_panics_alone_in_a_handled_error_is_published() {
  in_a_child_process("a_cause_that_panics_alone_in_a_handled_error_is_published", |handling| {
    handling.handle(Kind::Caused);
    assert_dropped(handling, 1, Source::Target);
    assert_eq!((handling.handled(), handling.decisions()), (1, 0), "the drop is no failure of the actor");
    assert_goes_on(handling);
  });
}

#[test]
fn a_cause_that_panics_alone_in_an_event_stays_inside() {
  in_a_child_process("a_cause_that_panics_alone_in_an_event_stays_inside", |handling| {
    handling.hear_nested(true);
    assert_eq!((handling.dropped(), handling.errors(), handling.source()), (1, 0, Source::Nobody));
    assert_eq!((handling.decisions(), handling.logged()), (1, 1), "no drop is a failure of the subscriber");
  });
}

/// The event of a failure holds the error and its cause, and keeps the panic of each inside (#3944).
#[test]
fn a_subscriber_that_drops_an_error_with_its_cause_goes_on() {
  in_a_child_process("a_subscriber_that_drops_an_error_with_its_cause_goes_on", |handling| {
    handling.hear_nested(false);
    assert_eq!((handling.dropped(), handling.errors(), handling.source()), (2, 0, Source::Nobody));
    assert_eq!((handling.decisions(), handling.logged()), (1, 1), "no drop is a failure of the subscriber");
  });
}

#[test]
fn an_error_of_a_last_hook_and_its_cause_are_dropped_one_by_one() {
  in_a_child_process("an_error_of_a_last_hook_and_its_cause_are_dropped_one_by_one", |handling| {
    handling.fail_hook(Hook::PostStop);
    assert_dropped(handling, 2, Source::Child);
    assert_eq!((handling.decisions(), handling.logged()), (0, 1), "nobody decides on a last hook");
  });
}

#[test]
fn an_error_of_a_hook_before_a_restart_and_its_cause_are_dropped_one_by_one() {
  in_a_child_process("an_error_of_a_hook_before_a_restart_and_its_cause_are_dropped_one_by_one", |handling| {
    handling.fail_hook(Hook::PreRestart);
    assert_dropped(handling, 2, Source::Child);
    assert_eq!((handling.decisions(), handling.logged(), handling.resumed()), (1, 1, 1), "the restart goes on");
  });
}

/// Sends `letter` with an error and its cause to an actor that has ended: once without a subscriber,
/// and then with one that holds the dead letter last. Nobody knows who that is, so the drop says
/// nothing (#3995).
fn assert_buried(handling: &mut Handling, letter: Letter) {
  for (has_reader, dropped) in [(false, 2), (true, 4)] {
    handling.bury_nested(letter, has_reader);
    assert_eq!((handling.dropped(), handling.errors(), handling.source()), (dropped, 0, Source::Nobody));
    assert_eq!((handling.decisions(), handling.logged()), (0, 0), "no drop is a failure of the subscriber");
  }
  assert_goes_on(handling);
}

#[test]
fn an_error_and_its_cause_in_a_dead_failed_message_stay_inside() {
  in_a_child_process("an_error_and_its_cause_in_a_dead_failed_message_stay_inside", |handling| {
    assert_buried(handling, Letter::Failed);
  });
}

#[test]
fn an_error_and_its_cause_in_a_dead_recreate_message_stay_inside() {
  in_a_child_process("an_error_and_its_cause_in_a_dead_recreate_message_stay_inside", |handling| {
    assert_buried(handling, Letter::Recreate);
  });
}

#[test]
fn an_error_and_its_cause_in_a_dead_resume_message_stay_inside() {
  in_a_child_process("an_error_and_its_cause_in_a_dead_resume_message_stay_inside", |handling| {
    assert_buried(handling, Letter::Resume);
  });
}

/// What the values of the actors have shown so far.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  handled: usize,
  answers: usize,
  dropped: usize,
  errors: usize,
  source: Source,
  decisions: usize,
  child_decisions: usize,
  resumed: usize,
  logged: usize,
  instances: usize,
  others_run: bool,
}

impl Observed {
  fn before_the_start() -> Self {
    Self {
      handled: 0,
      answers: 0,
      dropped: 0,
      errors: 0,
      source: Source::Nobody,
      decisions: 0,
      child_decisions: 0,
      resumed: 0,
      logged: 0,
      instances: 0,
      others_run: true,
    }
  }

  fn of(handling: &Handling) -> Self {
    Self {
      handled: handling.handled(),
      answers: handling.answers(),
      dropped: handling.dropped(),
      errors: handling.errors(),
      source: handling.source(),
      decisions: handling.decisions(),
      child_decisions: handling.child_decisions(),
      resumed: handling.resumed(),
      logged: handling.logged(),
      instances: handling.instances(),
      others_run: handling.others_run(),
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("handled", self.handled.to_string()),
      ("answers", self.answers.to_string()),
      ("dropped", self.dropped.to_string()),
      ("errors", self.errors.to_string()),
      ("source", format!("{:?}", self.source)),
      ("decisions", self.decisions.to_string()),
      ("childDecisions", self.child_decisions.to_string()),
      ("resumed", self.resumed.to_string()),
      ("logged", self.logged.to_string()),
      ("instances", self.instances.to_string()),
      ("othersRun", self.others_run.to_string()),
    ]
  }
}

/// What the walk lets the system do.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Act {
  Handle(Kind),
  Answer,
  Fail(Failing),
  FailByTimer,
  FailChild,
  EndError(Holder),
  FailRestarts(Supervisor, usize),
  StopKeeper(usize),
  RestartKeeper(usize),
  RecoverChild(usize),
  EndNested(Cleanup, bool),
  /// Whether the cause panics alone.
  HearNested(bool),
  FailHook(Hook),
  /// Whether a subscriber holds the dead letter.
  BuryNested(Letter, bool),
}

impl Act {
  const ALL: [Self; 44] = [
    Self::Handle(Kind::Told),
    Self::Handle(Kind::Selected),
    Self::Handle(Kind::Identified),
    Self::Handle(Kind::Caused),
    Self::Answer,
    Self::Fail(Failing::Returned),
    Self::Fail(Failing::Panicked),
    Self::FailByTimer,
    Self::FailChild,
    Self::EndError(Holder::ResumedChild),
    Self::EndError(Holder::UncreatedChild),
    Self::EndError(Holder::LeavingChild),
    Self::EndError(Holder::DecidingGuardian),
    Self::EndError(Holder::UnawareGuardian),
    Self::FailRestarts(Supervisor::StoppingGuardian, 1),
    Self::FailRestarts(Supervisor::StoppingGuardian, 2),
    Self::FailRestarts(Supervisor::StoppingParent, 1),
    Self::FailRestarts(Supervisor::StoppingParent, 2),
    Self::StopKeeper(1),
    Self::StopKeeper(2),
    Self::RestartKeeper(1),
    Self::RestartKeeper(2),
    Self::RecoverChild(0),
    Self::RecoverChild(1),
    Self::EndNested(Cleanup::GuardianDecides, false),
    Self::EndNested(Cleanup::GuardianDecides, true),
    Self::EndNested(Cleanup::RestartFails, false),
    Self::EndNested(Cleanup::RestartFails, true),
    Self::EndNested(Cleanup::KeeperStops, false),
    Self::EndNested(Cleanup::KeeperStops, true),
    Self::EndNested(Cleanup::KeeperRestarts, false),
    Self::EndNested(Cleanup::KeeperRestarts, true),
    Self::EndNested(Cleanup::ChildRecovers, false),
    Self::EndNested(Cleanup::ChildRecovers, true),
    Self::HearNested(false),
    Self::HearNested(true),
    Self::FailHook(Hook::PreRestart),
    Self::FailHook(Hook::PostStop),
    Self::BuryNested(Letter::Failed, false),
    Self::BuryNested(Letter::Failed, true),
    Self::BuryNested(Letter::Recreate, false),
    Self::BuryNested(Letter::Recreate, true),
    Self::BuryNested(Letter::Resume, false),
    Self::BuryNested(Letter::Resume, true),
  ];

  /// Tells whether other actors than the target take part, so that it keeps its failed message.
  const fn is_elsewhere(self) -> bool {
    !matches!(self, Self::Handle(_) | Self::Answer | Self::Fail(_) | Self::FailByTimer | Self::FailChild)
  }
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
    let handling = self.live.as_mut().expect("the walk has started the actor");
    match act {
      | Act::Handle(kind) => handling.handle(kind),
      | Act::Answer => handling.ping(),
      | Act::Fail(failing) => handling.fail(failing),
      | Act::FailByTimer => handling.fail_by_timer(),
      | Act::FailChild => handling.fail_child(),
      | Act::EndError(holder) => handling.end_error(holder),
      | Act::FailRestarts(supervisor, restarts) => handling.fail_restarts(supervisor, restarts),
      | Act::StopKeeper(restarts) => handling.stop_keeper(restarts),
      | Act::RestartKeeper(restarts) => handling.restart_keeper(restarts),
      | Act::RecoverChild(restarts) => handling.recover_child(restarts),
      | Act::EndNested(cleanup, is_logged) => handling.end_nested(cleanup, is_logged),
      | Act::HearNested(is_cause_alone) => handling.hear_nested(is_cause_alone),
      | Act::FailHook(hook) => handling.fail_hook(hook),
      | Act::BuryNested(letter, has_reader) => handling.bury_nested(letter, has_reader),
    }
    self.acts.borrow_mut().insert((act, self.keeps_failed));
    self.keeps_failed = matches!(act, Act::Fail(_)) || (act.is_elsewhere() && self.keeps_failed);
  }
}

/// Returns what a broken model calls for in its mutant.
fn act_of_mutant(action: &str) -> Option<Act> {
  Some(match action {
    | "mutantHandledEscapes" | "mutantDropFailsActor" | "mutantDropIsSilent" => Act::Handle(Kind::Told),
    | "mutantSelectedEscapes" => Act::Handle(Kind::Selected),
    | "mutantIdentifiedEscapes" => Act::Handle(Kind::Identified),
    | "mutantTimerSelectionEscapes" => Act::FailByTimer,
    | "mutantResumedErrorEscapes" => Act::EndError(Holder::ResumedChild),
    | "mutantUncreatedErrorEscapes" => Act::EndError(Holder::UncreatedChild),
    | "mutantLeavingErrorEscapes" | "mutantLeavingErrorIsDecided" => Act::EndError(Holder::LeavingChild),
    | "mutantDecidedErrorEscapes" => Act::EndError(Holder::DecidingGuardian),
    | "mutantUnawareErrorEscapes" => Act::EndError(Holder::UnawareGuardian),
    | "mutantRestartErrorsShareCatcher" => Act::FailRestarts(Supervisor::StoppingGuardian, 2),
    | "mutantReplacedErrorsShareCatcher" => Act::FailRestarts(Supervisor::StoppingParent, 1),
    | "mutantStoppedErrorsShareCatcher" => Act::StopKeeper(1),
    | "mutantRestartedErrorsShareCatcher" => Act::RestartKeeper(2),
    | "mutantRecoveredErrorsShareCatcher" => Act::RecoverChild(1),
    | "mutantNestedErrorsShareCatcher" => Act::EndNested(Cleanup::GuardianDecides, false),
    | "mutantKeptNestedErrorsShareCatcher" => Act::EndNested(Cleanup::KeeperStops, true),
    | "mutantHeardErrorsShareDrop" => Act::HearNested(false),
    | "mutantHeardPanicGoesOn" => Act::HearNested(true),
    | "mutantCauseIsHushed" => Act::Handle(Kind::Caused),
    | "mutantHookErrorsEscape" => Act::FailHook(Hook::PostStop),
    | "mutantLetterErrorsShareDrop" => Act::BuryNested(Letter::Failed, false),
    | "mutantLetterPanicGoesOn" => Act::BuryNested(Letter::Recreate, true),
    | "mutantPanicPassesForDrop" => Act::Fail(Failing::Panicked),
    | "mutantResumedEscapes" | "mutantFailedMessageStays" => Act::Answer,
    | "mutantReplacedEscapes" => Act::FailChild,
    | _ => return None,
  })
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
      | "handle" => self.act(Act::Handle(pick(step, "kind")?)),
      | "answer" => self.act(Act::Answer),
      | "failReceive" => self.act(Act::Fail(pick(step, "failing")?)),
      | "failByTimer" => self.act(Act::FailByTimer),
      | "failChild" => self.act(Act::FailChild),
      | "endError" => self.act(Act::EndError(pick(step, "holder")?)),
      | "failRestarts" => self.act(Act::FailRestarts(pick(step, "supervisor")?, pick(step, "restarts")?)),
      | "stopKeeper" => self.act(Act::StopKeeper(pick(step, "restarts")?)),
      | "restartKeeper" => self.act(Act::RestartKeeper(pick(step, "restarts")?)),
      | "recoverChild" => self.act(Act::RecoverChild(pick(step, "restarts")?)),
      | "endNested" => self.act(Act::EndNested(pick(step, "cleanup")?, pick(step, "isLogged")?)),
      | "hearNested" => self.act(Act::HearNested(pick(step, "isCauseAlone")?)),
      | "failHook" => self.act(Act::FailHook(pick(step, "hook")?)),
      | "buryNested" => self.act(Act::BuryNested(pick(step, "letter")?, pick(step, "hasReader")?)),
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
  let mut acts = Acts::new();
  for (step, walks) in [("step", WALKS), ("nestedStep", NESTED_WALKS)] {
    let (differences, taken) = replay(mode, step, walks);
    assert_eq!(differences, Differences::new(), "the drops of messages and errors follow {step} of {MAIN}.qnt");
    acts.extend(taken);
  }
  for (act, keeps_failed) in Act::ALL.into_iter().flat_map(|act| [(act, false), (act, true)]) {
    assert!(acts.contains(&(act, keeps_failed)), "walks take {act:?} with a failed message kept: {keeps_failed}");
  }
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

const SILENT: ExpectedDiff = ("errors", "0", "1");
const SYSTEM_ENDS: ExpectedDiff = ("othersRun", "false", "true");

/// Returns the differences of a model in which the panic of a drop by `source` leaves the actor.
fn escape_from(source: &'static str) -> Vec<ExpectedDiff> {
  vec![SILENT, ("source", "Nobody", source), SYSTEM_ENDS]
}

/// Returns the differences of a model that takes `mutant` in the first message of the actor.
fn differences_of_first(mutant: &str) -> Vec<ExpectedDiff> {
  match mutant {
    | "HandledEscapes" | "SelectedEscapes" | "IdentifiedEscapes" => escape_from("Target"),
    | "TimerSelectionEscapes" => [escape_from("Target"), vec![("decisions", "0", "1")]].concat(),
    | "ResumedErrorEscapes" | "UncreatedErrorEscapes" => [escape_from("Child"), vec![("resumed", "0", "1")]].concat(),
    | "LeavingErrorEscapes" => escape_from("Child"),
    | "DecidedErrorEscapes" | "UnawareErrorEscapes" => escape_from("Guardian"),
    | "RestartErrorsShareCatcher" => vec![("errors", "0", "3"), ("source", "Nobody", "Guardian"), SYSTEM_ENDS],
    | "ReplacedErrorsShareCatcher" => vec![("errors", "0", "2"), ("source", "Nobody", "Parent"), SYSTEM_ENDS],
    | "StoppedErrorsShareCatcher" => vec![("errors", "0", "2"), ("source", "Nobody", "Keeper"), SYSTEM_ENDS],
    | "RestartedErrorsShareCatcher" => vec![("errors", "0", "3"), ("source", "Nobody", "Keeper"), SYSTEM_ENDS],
    | "RecoveredErrorsShareCatcher" => {
      vec![("errors", "0", "2"), ("source", "Nobody", "Child"), ("resumed", "0", "1"), SYSTEM_ENDS]
    },
    | "NestedErrorsShareCatcher" => vec![("errors", "0", "2"), ("source", "Nobody", "Guardian"), SYSTEM_ENDS],
    | "KeptNestedErrorsShareCatcher" => vec![("errors", "0", "2"), ("source", "Nobody", "Keeper"), SYSTEM_ENDS],
    | "HeardErrorsShareDrop" | "LetterErrorsShareDrop" => vec![SYSTEM_ENDS],
    | "HookErrorsEscape" => vec![("errors", "0", "2"), ("source", "Nobody", "Child"), SYSTEM_ENDS],
    | "DropFailsActor" | "LeavingErrorIsDecided" => vec![("decisions", "1", "0")],
    | "DropIsSilent" | "CauseIsHushed" => vec![SILENT, ("source", "Nobody", "Target")],
    | "HeardPanicGoesOn" | "LetterPanicGoesOn" => vec![("errors", "1", "0"), ("source", "Listener", "Nobody")],
    | "PanicPassesForDrop" => {
      vec![("dropped", "1", "0"), ("errors", "1", "0"), ("source", "Target", "Nobody"), ("decisions", "0", "1")]
    },
    | other => panic!("no differences of {other}"),
  }
}

/// Returns the differences of a model that takes `mutant` behind a failed message.
fn differences_of_resumed(mutant: &str) -> Vec<ExpectedDiff> {
  match mutant {
    | "ResumedEscapes" => [escape_from("Target"), vec![("answers", "0", "1")]].concat(),
    | "ReplacedEscapes" => [escape_from("Target"), vec![("childDecisions", "0", "1")]].concat(),
    | "FailedMessageStays" => vec![("dropped", "0", "1"), SILENT, ("source", "Nobody", "Target")],
    | other => panic!("no differences of {other}"),
  }
}

/// Every walk that leaves `mutant` leaves it right after it, in all of `expected` and nothing else.
fn rejects(mode: ReplayMode, mutant: &str, expected: &[ExpectedDiff], walks: (usize, usize)) {
  let (differences, _) = replay(mode, &format!("mutantStep{mutant}"), walks);
  assert_eq!(differences, differences_after(&format!("mutant{mutant}"), expected), "walks with mutant{mutant}");
}

fn rejects_each_mutant(mode: ReplayMode) {
  for mutant in [
    "HandledEscapes",
    "SelectedEscapes",
    "IdentifiedEscapes",
    "TimerSelectionEscapes",
    "ResumedErrorEscapes",
    "UncreatedErrorEscapes",
    "LeavingErrorEscapes",
    "DecidedErrorEscapes",
    "UnawareErrorEscapes",
    "RestartErrorsShareCatcher",
    "ReplacedErrorsShareCatcher",
    "StoppedErrorsShareCatcher",
    "RestartedErrorsShareCatcher",
    "RecoveredErrorsShareCatcher",
    "NestedErrorsShareCatcher",
    "KeptNestedErrorsShareCatcher",
    "HeardErrorsShareDrop",
    "HookErrorsEscape",
    "DropFailsActor",
    "DropIsSilent",
    "CauseIsHushed",
    "HeardPanicGoesOn",
    "LetterErrorsShareDrop",
    "LetterPanicGoesOn",
    "PanicPassesForDrop",
    "LeavingErrorIsDecided",
  ] {
    rejects(mode, mutant, &differences_of_first(mutant), MUTANT_WALKS);
  }
  for mutant in ["ResumedEscapes", "ReplacedEscapes", "FailedMessageStays"] {
    rejects(mode, mutant, &differences_of_resumed(mutant), RESUMED_MUTANT_WALKS);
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

/// Two values that a model and a system may disagree on.
#[derive(Debug, Deserialize)]
struct Pair(u8, u8);

impl Fields for Pair {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![("left", self.0.to_string()), ("right", self.1.to_string())]
  }
}

/// Two walks that each show one half of a divergence do not pass for a walk that shows all of it.
#[test]
fn the_divergences_of_two_walks_are_not_put_together() {
  let differences_of = |walks: &[Pair]| {
    let trail = Rc::new(RefCell::new(Trail::default()));
    for Pair(left, right) in walks {
      assert!(trail.borrow_mut().begin("init"), "a new walk starts in the model");
      let model = SeqDeserializer::<_, ValueError>::new([0u8, 0].into_iter());
      let model = Compared::<Pair>::deserialize(model).expect("two values");
      assert_eq!(model, Compared::observed(Pair(*left, *right), &trail), "the trail notes what differs");
    }
    let (_, differences) = trail.borrow().outcome();
    differences
  };
  let whole = differences_after("init", &[("left", "0", "1"), ("right", "0", "1")]);
  assert_eq!(differences_of(&[Pair(1, 1), Pair(1, 1)]), whole, "both walks show all of it");
  assert_ne!(differences_of(&[Pair(1, 0), Pair(0, 1)]), whole, "each walk shows one half");
  assert_ne!(differences_of(&[Pair(1, 1), Pair(1, 0)]), whole, "the second walk shows one half");
}

#[test]
fn handled_message_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn handled_message_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
