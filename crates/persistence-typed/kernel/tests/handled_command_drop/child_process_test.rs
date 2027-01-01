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

//! What a persistent actor does with a command when every value of the user panics as it is dropped
//! (#4039).
//!
//! A second panic while the first one unwinds aborts the process, and a panic that leaves the run of a
//! mailbox ends it. So every case runs in a child process of this binary, whose end is part of the
//! check. Pekko leaves the values to the garbage collector. A failed write stops the actor with the
//! failure of the store (`Running.scala:319-354`), and nothing else does.

use std::env;
use std::io::{self, Write};
use std::process::{Command, ExitStatus};

use super::stage::{handle, Case, End, Kind, Shown, Told};

const IN_CHILD: &str = "FRAKTOR_HANDLED_COMMAND_DROP_CHILD";

/// Runs the test `name` with `told` in a child process, and returns its end and what it wrote.
fn run_child(name: &str, told: &str) -> (ExitStatus, String) {
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("handled_command_drop::child_process_test::{name}"), "--nocapture"])
    .env(IN_CHILD, told)
    .output()
    .expect("the test binary runs again");
  let text = [output.stdout, output.stderr].map(|bytes| String::from_utf8_lossy(&bytes).into_owned()).concat();
  (output.status, text)
}

/// The drops of the values change nothing of what the actor does with the commands.
fn assert_handles(name: &str, kind: Kind, end: End, told: Told) {
  if env::var_os(IN_CHILD).is_some() {
    for drops_panic in [false, true] {
      // An actor that has failed handles nothing any more.
      let followers = usize::from(told == Told::Nothing);
      let expected = Shown { told, followers, commands_left: 0, process_runs: true };
      assert_eq!(handle(Case { kind, end, drops_panic }), expected, "the drops panic: {drops_panic}");
    }
    return;
  }
  let (status, text) = run_child(name, "both");
  assert!(status.success(), "{name} ended with {status}:\n{text}");
  assert!(text.contains("1 passed"), "the child ran no test:\n{text}");
}

#[test]
fn a_state_that_is_written() {
  assert_handles("a_state_that_is_written", Kind::StateSourced, End::Written, Told::Nothing);
}

#[test]
fn a_state_that_is_deleted() {
  assert_handles("a_state_that_is_deleted", Kind::StateSourced, End::OtherwiseWritten, Told::Nothing);
}

#[test]
fn a_state_that_is_read_again() {
  assert_handles("a_state_that_is_read_again", Kind::StateSourced, End::Recovered, Told::Nothing);
}

/// The reproduction of #4039.
#[test]
fn a_state_that_no_serializer_takes() {
  assert_handles("a_state_that_no_serializer_takes", Kind::StateSourced, End::Refused, Told::Refusal);
}

#[test]
fn a_state_that_its_adapter_fails_for() {
  assert_handles("a_state_that_its_adapter_fails_for", Kind::StateSourced, End::Unadapted, Told::Crash);
}

#[test]
fn a_command_that_the_handler_of_a_state_fails_for() {
  assert_handles("a_command_that_the_handler_of_a_state_fails_for", Kind::StateSourced, End::Crashed, Told::Crash);
}

#[test]
fn a_command_that_a_state_leaves_unhandled() {
  assert_handles("a_command_that_a_state_leaves_unhandled", Kind::StateSourced, End::Unhandled, Told::Nothing);
}

#[test]
fn an_event_that_is_written() {
  assert_handles("an_event_that_is_written", Kind::EventSourced, End::Written, Told::Nothing);
}

#[test]
fn two_events_that_are_written_at_once() {
  assert_handles("two_events_that_are_written_at_once", Kind::EventSourced, End::OtherwiseWritten, Told::Nothing);
}

#[test]
fn an_event_that_is_replayed() {
  assert_handles("an_event_that_is_replayed", Kind::EventSourced, End::Recovered, Told::Nothing);
}

#[test]
fn an_event_that_no_serializer_takes() {
  assert_handles("an_event_that_no_serializer_takes", Kind::EventSourced, End::Refused, Told::Refusal);
}

#[test]
fn an_event_that_its_adapter_fails_for() {
  assert_handles("an_event_that_its_adapter_fails_for", Kind::EventSourced, End::Unadapted, Told::Crash);
}

#[test]
fn a_command_that_the_handler_of_events_fails_for() {
  assert_handles("a_command_that_the_handler_of_events_fails_for", Kind::EventSourced, End::Crashed, Told::Crash);
}

#[test]
fn a_command_that_events_leave_unhandled() {
  assert_handles("a_command_that_events_leave_unhandled", Kind::EventSourced, End::Unhandled, Told::Nothing);
}

#[test]
fn a_command_that_finds_the_stash_of_states_full() {
  let name = "a_command_that_finds_the_stash_of_states_full";
  assert_handles(name, Kind::StateSourced, End::Overstashed, Told::Overflow);
}

#[test]
fn a_command_that_finds_the_stash_of_events_full() {
  let name = "a_command_that_finds_the_stash_of_events_full";
  assert_handles(name, Kind::EventSourced, End::Overstashed, Told::Overflow);
}

#[test]
fn two_commands_during_the_write_of_a_state() {
  assert_handles("two_commands_during_the_write_of_a_state", Kind::StateSourced, End::Crowded, Told::Overflow);
}

#[test]
fn two_commands_during_the_write_of_an_event() {
  assert_handles("two_commands_during_the_write_of_an_event", Kind::EventSourced, End::Crowded, Told::Overflow);
}

#[test]
fn a_command_that_an_actor_with_states_discards() {
  assert_handles("a_command_that_an_actor_with_states_discards", Kind::StateSourced, End::Discarded, Told::Nothing);
}

#[test]
fn a_command_that_an_actor_with_events_discards() {
  assert_handles("a_command_that_an_actor_with_events_discards", Kind::EventSourced, End::Discarded, Told::Nothing);
}

#[test]
fn the_event_handler_fails_for_an_event() {
  assert_handles("the_event_handler_fails_for_an_event", Kind::EventSourced, End::Unapplied, Told::Crash);
}

#[test]
fn the_tagger_fails_for_an_event() {
  assert_handles("the_tagger_fails_for_an_event", Kind::EventSourced, End::Untagged, Told::Crash);
}

#[test]
fn no_manifest_is_made_for_an_event() {
  assert_handles("no_manifest_is_made_for_an_event", Kind::EventSourced, End::Unnamed, Told::Crash);
}

#[test]
fn the_clock_fails_for_an_event() {
  assert_handles("the_clock_fails_for_an_event", Kind::EventSourced, End::Undated, Told::Crash);
}

#[test]
fn the_snapshot_predicate_fails_for_an_event() {
  assert_handles("the_snapshot_predicate_fails_for_an_event", Kind::EventSourced, End::Unjudged, Told::Crash);
}

#[test]
fn the_clock_fails_for_a_state() {
  assert_handles("the_clock_fails_for_a_state", Kind::StateSourced, End::Undated, Told::Crash);
}

/// The test that handles the commands of one case as a child of a replay.
const ONE_CASE: &str = "a_child_tells_its_parent_what_a_case_has_shown";
/// The exit status of a test binary that runs to its end with a failed test.
const TEST_FAILED: i32 = 101;
/// What stands before the result of a child in its output.
const SHOWN: &str = "the case has shown: ";

/// Runs `case` in a child process. One that has ended has shown nothing but its end.
///
/// # Panics
///
/// Panics when the test in the child fails, which is no end of the process.
pub(super) fn handle_in_a_child(case: Case) -> Shown {
  let place = Case::all().iter().position(|known| *known == case).expect("the test knows every case");
  let (status, text) = run_child(ONE_CASE, &place.to_string());
  assert_ne!(status.code(), Some(TEST_FAILED), "{case:?} fails in the child:\n{text}");
  let line = text.split(SHOWN).nth(1).and_then(|rest| rest.lines().next());
  match line {
    | Some(line) if status.success() => Shown::parse(line),
    | _ => Shown { process_runs: false, ..Shown::NOTHING },
  }
}

#[test]
fn a_child_tells_its_parent_what_a_case_has_shown() {
  if let Ok(place) = env::var(IN_CHILD) {
    let shown = handle(Case::all()[place.parse::<usize>().expect("the place of a case")]);
    return writeln!(io::stdout(), "\n{SHOWN}{shown}").expect("the parent reads the output");
  }
  let case = Case { kind: Kind::StateSourced, end: End::Refused, drops_panic: false };
  let expected = Shown { told: Told::Refusal, followers: 0, commands_left: 0, process_runs: true };
  assert_eq!(handle_in_a_child(case), expected);
}
