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

//! What the question answers at each place of a run, from the end that comes in the
//! middle of it on: a forced end, and a start that is given up (#3870). The places
//! are those of the replay in the module above, and need no quint CLI.

use alloc::{vec, vec::Vec};

use super::{
  has_an_open_mailbox_or_a_frame, LastCode, LivenessDriver, Question, Reached, SharedTables, BETWEEN, MESSAGE, OVER,
  POST_RESTART, PRE_RESTART, RESTARTING, TAKEN,
};

/// One step of the driver's thread, or the place where the run stands after it
/// went on.
#[derive(Clone, Copy)]
enum Turn {
  Sends,
  AsksToRestart,
  CutsOff,
  GivesUpStart,
  GoesOnTo(&'static str),
}

/// Takes `turns`, then `end`, and then lets the run go on to its end. Returns what
/// `question` answers about the actor from `end` on, at each place of the run.
fn answers_from(end: Turn, question: Question, turns: &[Turn], rest: &[&'static str]) -> Vec<bool> {
  let mut driver = LivenessDriver::new(LastCode::PostStop, question, Reached::default());
  let rest = rest.iter().map(|place| Turn::GoesOnTo(place));
  let mut answers = Vec::new();
  for turn in turns.iter().copied().chain([end]).chain(rest) {
    match turn {
      | Turn::Sends => driver.actor.tell(1_u32, driver.executor.dead_letters()),
      | Turn::AsksToRestart => driver.restart_as_a_sibling(),
      | Turn::CutsOff => driver.executor.force_release(),
      | Turn::GivesUpStart => driver.gives_up_start(),
      | Turn::GoesOnTo(place) => {
        driver.go_on().expect("the run goes on");
        assert_eq!(driver.place(), place);
      },
    }
    if driver.mailbox.is_closed() {
      answers.push(driver.ask());
    } else {
      assert!(driver.ask(), "an actor with an open mailbox lives at {}", driver.place());
    }
  }
  answers
}

const TO_BETWEEN: [Turn; 2] = [Turn::Sends, Turn::GoesOnTo(BETWEEN)];
const TO_TAKEN: [Turn; 3] = [Turn::Sends, Turn::GoesOnTo(BETWEEN), Turn::GoesOnTo(TAKEN)];
const TO_MESSAGE: [Turn; 4] = [Turn::Sends, Turn::GoesOnTo(BETWEEN), Turn::GoesOnTo(TAKEN), Turn::GoesOnTo(MESSAGE)];
const TO_PRE_RESTART: [Turn; 2] = [Turn::AsksToRestart, Turn::GoesOnTo(PRE_RESTART)];
const TO_RESTARTING: [Turn; 3] = [Turn::AsksToRestart, Turn::GoesOnTo(PRE_RESTART), Turn::GoesOnTo(RESTARTING)];

/// The two windows of #3870: the run has a message in its hand, or stands
/// between the hooks of a restart, when another thread ends the system.
const WINDOWS: [(&[Turn], &[&str]); 2] = [(&TO_TAKEN, &[MESSAGE, OVER]), (&TO_RESTARTING, &[POST_RESTART, OVER])];

#[test]
fn a_forced_end_between_two_frames_of_a_run_is_not_taken_back() {
  for (turns, rest) in WINDOWS {
    let answers = answers_from(Turn::CutsOff, SharedTables::is_live, turns, rest);
    assert_eq!(answers, [true, true, false], "the actor lives until its run lets go of it, before {rest:?}");
  }
}

// Negative control: the question before #3870 leaves exactly this trace.
#[test]
fn the_question_before_3870_takes_a_forced_end_back() {
  for (turns, rest) in WINDOWS {
    let answers = answers_from(Turn::CutsOff, has_an_open_mailbox_or_a_frame, turns, rest);
    assert_eq!(answers, [false, true, false], "ended, alive in the next frame, and ended, before {rest:?}");
  }
}

/// Where a run stands when the start of its actor is given up, the places that are left,
/// and what the question before #3870 answers from then on, at each of them.
type GivenUp = (&'static [Turn], &'static [&'static str], &'static [bool]);

const GIVEN_UP: [GivenUp; 5] = [
  (&TO_BETWEEN, &[OVER], &[false, false]),
  (&TO_TAKEN, &[MESSAGE, OVER], &[false, true, false]),
  (&TO_MESSAGE, &[OVER], &[true, false]),
  (&TO_PRE_RESTART, &[RESTARTING, POST_RESTART, OVER], &[true, false, true, false]),
  (&TO_RESTARTING, &[POST_RESTART, OVER], &[false, true, false]),
];

// The end of a start that is given up has been told, so it holds at once and for good,
// also while the last frames of the actor run.
#[test]
fn a_start_that_is_given_up_in_a_run_ends_the_actor_at_once() {
  for (turns, rest, _) in GIVEN_UP {
    let answers = answers_from(Turn::GivesUpStart, SharedTables::is_live, turns, rest);
    assert_eq!(answers, vec![false; rest.len() + 1], "the actor has ended from the start of {rest:?} on");
  }
}

// Negative control: the question before #3870 calls the actor live in each frame that is
// left, after its end was told.
#[test]
fn the_question_before_3870_keeps_an_actor_alive_whose_start_was_given_up() {
  for (turns, rest, before) in GIVEN_UP {
    let answers = answers_from(Turn::GivesUpStart, has_an_open_mailbox_or_a_frame, turns, rest);
    assert_eq!(answers, before, "alive in every frame that is left, from the end before {rest:?} on");
  }
}
