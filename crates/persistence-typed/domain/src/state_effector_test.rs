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

//! Every phase with every event, over the machines that an actor can reach.

extern crate std;

use std::{vec, vec::Vec};

use super::{
  StateCommandAdmit, StateEffectorEvent as Event, StateEffectorMachine, StateEffectorPhase as Phase, StateEffectorStep,
};
use crate::StateRevision;

fn after(events: &[Event]) -> StateEffectorMachine {
  events.iter().fold(StateEffectorMachine::new(), |machine, event| machine.step(*event).0)
}

fn loaded(revision: u64) -> Event {
  Event::GetSucceeded { revision: StateRevision::new(revision) }
}

fn phases() -> Vec<StateEffectorMachine> {
  let to_running = [Event::PermitGranted, loaded(4)];
  vec![
    after(&[]),
    after(&to_running[..1]),
    after(&to_running),
    after(&[to_running[0], to_running[1], Event::BeginPersist]),
    after(&[Event::Ended]),
  ]
}

#[test]
fn a_recovery_returns_its_permit_however_it_ends() {
  for event in [loaded(4), Event::GetFailed, Event::RecoveryTimedOut, Event::Ended] {
    let (next, step) = after(&[Event::PermitGranted]).step(event);
    assert!(step.return_permit && step.cancel_timer, "{event:?}");
    assert!(!next.step(Event::Ended).1.return_permit, "{event:?} returns it once");
  }
}

#[test]
fn a_failed_recovery_signals_and_fails_the_actor() {
  for event in [Event::GetFailed, Event::RecoveryTimedOut] {
    let (next, step) = after(&[Event::PermitGranted]).step(event);
    assert_eq!(next.phase(), Phase::Stopped);
    assert!(step.emit_recovery_failed && step.fail_actor && !step.emit_recovery_completed);
  }
}

#[test]
fn a_permit_that_nobody_waits_for_goes_back() {
  for machine in phases().into_iter().skip(1) {
    let (next, step) = machine.step(Event::PermitGranted);
    assert_eq!(next, machine);
    assert_eq!(step, StateEffectorStep { return_permit: true, ..StateEffectorStep::IGNORED });
  }
}

#[test]
fn a_write_names_the_next_revision_and_commits_it_on_success() {
  for begin in [Event::BeginPersist, Event::BeginDelete] {
    let (writing, step) = after(&[Event::PermitGranted, loaded(4)]).step(begin);
    assert_eq!(step.proposed_revision, Some(StateRevision::new(5)));
    assert_eq!((writing.committed_revision().value(), writing.current_revision().value()), (4, 5));
    let written = writing.step(Event::WriteSucceeded).0;
    assert_eq!((written.phase(), written.committed_revision().value()), (Phase::Running, 5));
    assert_eq!(writing.step(begin), (writing, StateEffectorStep::IGNORED), "one write at a time");
  }
}

#[test]
fn no_write_follows_the_last_revision() {
  let last = after(&[Event::PermitGranted, loaded(u64::MAX)]);
  assert_eq!(last.step(Event::BeginPersist), (last, StateEffectorStep::IGNORED));
  let before = after(&[Event::PermitGranted, loaded(u64::MAX - 1)]);
  assert_eq!(before.step(Event::BeginDelete).1.proposed_revision, Some(StateRevision::new(u64::MAX)));
}

#[test]
fn a_failed_write_fails_the_actor_and_commits_nothing() {
  for event in [Event::WriteFailed, Event::RevisionConflict] {
    let (next, step) = after(&[Event::PermitGranted, loaded(4), Event::BeginPersist]).step(event);
    assert!(step.fail_actor);
    assert_eq!(
      (next.phase(), next.committed_revision().value(), next.current_revision().value()),
      (Phase::Stopped, 4, 5)
    );
  }
}

#[test]
fn a_poison_pill_waits_for_the_store_and_the_stash() {
  for machine in phases() {
    let (next, step) = machine.step(Event::PoisonPill { idle: false });
    assert_eq!(step.stop_actor, machine.phase() == Phase::Stopped);
    assert!(next.is_poisoned());
  }
  let (stopped, step) = after(&[Event::PermitGranted, loaded(4)]).step(Event::PoisonPill { idle: true });
  assert_eq!((stopped.phase(), step.stop_actor), (Phase::Stopped, true));
  let pill = Event::PoisonPill { idle: true };
  let recovered = after(&[pill, Event::PermitGranted, loaded(4)]);
  assert_eq!(recovered.phase(), Phase::Running);
  assert!(recovered.step(Event::StashDrained).1.stop_actor);
  assert!(!after(&[Event::PermitGranted, loaded(4)]).step(Event::StashDrained).1.stop_actor);
}

#[test]
fn commands_wait_while_the_actor_is_busy() {
  let verdicts =
    |stashed| phases().into_iter().map(move |machine| machine.admit_command(stashed, 2)).collect::<Vec<_>>();
  let (stash, full) = (StateCommandAdmit::Stash, StateCommandAdmit::Overflow);
  let (now, stopped) = (StateCommandAdmit::HandleNow, StateCommandAdmit::Stopped);
  assert_eq!(verdicts(1), [stash, stash, now, stash, stopped]);
  assert_eq!(verdicts(2), [full, full, now, full, stopped]);
  let poisoned = after(&[Event::PoisonPill { idle: true }]);
  assert_eq!(poisoned.admit_command(0, 2), StateCommandAdmit::Unhandled);
}

#[test]
fn a_question_waits_also_after_a_poison_pill() {
  let pill = Event::PoisonPill { idle: false };
  let verdicts = |pills: &[Event], stashed, capacity| {
    let poisoned =
      phases().into_iter().map(|machine| pills.iter().fold(machine, |machine, pill| machine.step(*pill).0));
    poisoned.map(|machine| machine.admit_question(stashed, capacity)).collect::<Vec<_>>()
  };
  let (stash, full, refused) = (StateCommandAdmit::Stash, StateCommandAdmit::Overflow, StateCommandAdmit::Unhandled);
  let (now, stopped) = (StateCommandAdmit::HandleNow, StateCommandAdmit::Stopped);
  assert_eq!(verdicts(&[], 1, 2), [stash, stash, now, stash, stopped]);
  assert_eq!(verdicts(&[pill], 1, 2), [refused, stash, now, stash, stopped]);
  for (stashed, capacity) in [(0, 0), (2, 2), (3, 2), (u64::MAX, u64::MAX)] {
    assert_eq!(verdicts(&[], stashed, capacity), [full, full, now, full, stopped]);
    assert_eq!(verdicts(&[pill], stashed, capacity), [refused, full, now, full, stopped]);
  }
}

#[test]
fn an_answer_of_another_phase_changes_nothing() {
  let answers = [loaded(9), Event::GetFailed, Event::RecoveryTimedOut, Event::WriteSucceeded, Event::WriteFailed];
  for (index, machine) in phases().into_iter().enumerate() {
    for answer in answers {
      let expected = matches!(answer, Event::WriteSucceeded | Event::WriteFailed);
      if index == 1 && !expected || index == 3 && expected {
        assert!(machine.step(answer).1.accepted);
      } else {
        assert_eq!(machine.step(answer), (machine, StateEffectorStep::IGNORED), "{machine:?} {answer:?}");
      }
    }
  }
}
