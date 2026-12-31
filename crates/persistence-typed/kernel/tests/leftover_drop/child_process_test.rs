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

//! What a persistent actor leaves behind when it stops or restarts, if the drops of the values panic
//! (#3933, #3906).
//!
//! A second panic while the first one unwinds would abort the process. So every case runs in a child
//! process of this binary, whose end is part of the check. Pekko leaves such values to the garbage
//! collector. It clears the stash at `PostStop` only to be friendly to it
//! (`EventSourcedBehaviorImpl.scala:237-242`, `DurableStateBehaviorImpl.scala:165-171`), and no failure
//! keeps the end of an actor from its parent and its watchers (`dungeon/FaultHandling.scala:247-276`).

use std::env;
use std::process::Command;

use super::stage::{Kind, Owner, Stage};

const IN_CHILD: &str = "FRAKTOR_LEFTOVER_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("leftover_drop::child_process_test::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

fn assert_stopped(stage: &Stage, post_stops: usize) {
  assert_eq!(stage.post_stops(), post_stops, "the signal handler sees `PostStop`");
  assert_eq!((stage.parent_told(), stage.watcher_told()), (1, 1), "the parent and the watcher get `Terminated`");
  assert_eq!(stage.errors(), 0, "nobody hears of the panics");
  assert!(stage.others_run(), "the system goes on");
}

fn assert_restarted(stage: &Stage) {
  assert_eq!(stage.pre_restarts(), 1, "the signal handler sees `PreRestart`");
  assert_eq!((stage.parent_told(), stage.watcher_told()), (0, 0), "the actor lives on");
  assert!(stage.waits_for_store(), "the new incarnation recovers");
  assert!(stage.others_run(), "the system goes on");
}

fn stop_during_recovery(kind: Kind, commands: usize) {
  let stage = Stage::new(kind, false);
  (0..commands).for_each(|_| stage.keep_command());
  stage.notes.arm();
  stage.stop();
  assert_eq!(stage.notes.dropped(Owner::Command), commands, "every command goes once");
  assert_stopped(&stage, 1);
}

fn restart_during_recovery(kind: Kind, commands: usize) {
  let stage = Stage::new(kind, false);
  (0..commands).for_each(|_| stage.keep_command());
  stage.notes.arm();
  stage.fail();
  assert_eq!(stage.notes.dropped(Owner::Command), commands, "every command goes once");
  assert_restarted(&stage);
  stage.stop();
  assert_stopped(&stage, 1);
}

/// The commands wait behind one whose handler fails (`EventSourcedBehaviorStashSpec.scala:432-460`).
fn restart_by_a_command(kind: Kind) {
  let stage = Stage::new(kind, false);
  stage.crash_later();
  (0..2).for_each(|_| stage.keep_command());
  stage.notes.arm();
  stage.succeed();
  assert_eq!(stage.notes.dropped(Owner::Command), 2, "every command goes once");
  assert_restarted(&stage);
}

/// The values of an open write, and the states before and after it.
fn stop_during_a_write(kind: Kind) {
  let stage = Stage::new(kind, false);
  stage.begin_write(false);
  stage.notes.arm();
  stage.stop();
  assert_open_write_is_gone(&stage, kind);
  assert_stopped(&stage, 1);
}

fn restart_during_a_write(kind: Kind) {
  let stage = Stage::new(kind, false);
  stage.begin_write(false);
  stage.notes.arm();
  stage.fail();
  assert_open_write_is_gone(&stage, kind);
  assert_restarted(&stage);
}

fn assert_open_write_is_gone(stage: &Stage, kind: Kind) {
  let written = if kind == Kind::EventSourced { 3 } else { 1 };
  assert_eq!(stage.notes.dropped(Owner::Write), written, "the events and the callback go once");
  assert_eq!(stage.notes.dropped(Owner::State), 2, "the states before and after the write go once");
}

/// The stash outlives a failure of the store (`EventSourcedBehaviorStashSpec.scala:462-478`). The
/// aggregate then stops before it has started again.
fn stop_during_a_backoff(kind: Kind) {
  let stage = Stage::new(kind, true);
  (0..2).for_each(|_| stage.keep_command());
  stage.notes.arm();
  stage.fail();
  assert_eq!(stage.notes.dropped(Owner::Command), 0, "the commands wait for the restart");
  stage.stop();
  assert_eq!(stage.notes.dropped(Owner::Command), 2, "every command goes once");
  assert_stopped(&stage, 0);
}

#[test]
fn event_sourced_stops_with_one_waiting_command() {
  in_a_child_process("event_sourced_stops_with_one_waiting_command", || stop_during_recovery(Kind::EventSourced, 1));
}

#[test]
fn event_sourced_stops_with_two_waiting_commands() {
  in_a_child_process("event_sourced_stops_with_two_waiting_commands", || stop_during_recovery(Kind::EventSourced, 2));
}

#[test]
fn event_sourced_restarts_with_one_waiting_command() {
  in_a_child_process("event_sourced_restarts_with_one_waiting_command", || {
    restart_during_recovery(Kind::EventSourced, 1)
  });
}

#[test]
fn event_sourced_restarts_with_two_waiting_commands() {
  in_a_child_process("event_sourced_restarts_with_two_waiting_commands", || {
    restart_during_recovery(Kind::EventSourced, 2)
  });
}

#[test]
fn event_sourced_restarts_for_a_command_before_two_others() {
  in_a_child_process("event_sourced_restarts_for_a_command_before_two_others", || {
    restart_by_a_command(Kind::EventSourced)
  });
}

#[test]
fn event_sourced_stops_during_a_write() {
  in_a_child_process("event_sourced_stops_during_a_write", || stop_during_a_write(Kind::EventSourced));
}

#[test]
fn event_sourced_restarts_during_a_write() {
  in_a_child_process("event_sourced_restarts_during_a_write", || restart_during_a_write(Kind::EventSourced));
}

#[test]
fn event_sourced_stops_during_a_backoff() {
  in_a_child_process("event_sourced_stops_during_a_backoff", || stop_during_a_backoff(Kind::EventSourced));
}

#[test]
fn state_sourced_stops_with_one_waiting_command() {
  in_a_child_process("state_sourced_stops_with_one_waiting_command", || stop_during_recovery(Kind::StateSourced, 1));
}

#[test]
fn state_sourced_stops_with_two_waiting_commands() {
  in_a_child_process("state_sourced_stops_with_two_waiting_commands", || stop_during_recovery(Kind::StateSourced, 2));
}

#[test]
fn state_sourced_restarts_with_one_waiting_command() {
  in_a_child_process("state_sourced_restarts_with_one_waiting_command", || {
    restart_during_recovery(Kind::StateSourced, 1)
  });
}

#[test]
fn state_sourced_restarts_with_two_waiting_commands() {
  in_a_child_process("state_sourced_restarts_with_two_waiting_commands", || {
    restart_during_recovery(Kind::StateSourced, 2)
  });
}

#[test]
fn state_sourced_restarts_for_a_command_before_two_others() {
  in_a_child_process("state_sourced_restarts_for_a_command_before_two_others", || {
    restart_by_a_command(Kind::StateSourced)
  });
}

#[test]
fn state_sourced_stops_during_a_write() {
  in_a_child_process("state_sourced_stops_during_a_write", || stop_during_a_write(Kind::StateSourced));
}

#[test]
fn state_sourced_restarts_during_a_write() {
  in_a_child_process("state_sourced_restarts_during_a_write", || restart_during_a_write(Kind::StateSourced));
}

/// The write fails, and the actor waits for its restart. The values of the write go, and the commands
/// behind it wait on. A drop that panics must not take the place of the failure of the store.
fn stop_during_a_backoff_after_a_write(kind: Kind) {
  let stage = Stage::new(kind, true);
  stage.begin_write(false);
  (0..2).for_each(|_| stage.keep_command());
  stage.notes.arm();
  stage.fail();
  assert_open_write_is_gone(&stage, kind);
  assert_eq!(stage.notes.dropped(Owner::Command), 0, "the commands wait for the restart");
  assert!(!stage.waits_for_store(), "the actor waits");
  stage.stop();
  assert_eq!(stage.notes.dropped(Owner::Command), 2, "every command goes once");
  assert_stopped(&stage, 0);
}

#[test]
fn event_sourced_stops_during_a_backoff_after_a_write() {
  in_a_child_process("event_sourced_stops_during_a_backoff_after_a_write", || {
    stop_during_a_backoff_after_a_write(Kind::EventSourced)
  });
}

#[test]
fn state_sourced_stops_during_a_backoff_after_a_write() {
  in_a_child_process("state_sourced_stops_during_a_backoff_after_a_write", || {
    stop_during_a_backoff_after_a_write(Kind::StateSourced)
  });
}

#[test]
fn state_sourced_stops_during_a_backoff() {
  in_a_child_process("state_sourced_stops_during_a_backoff", || stop_during_a_backoff(Kind::StateSourced));
}

/// The unstashes wait for the end of the write, and go with the actor or with its incarnation
/// (`StashManagement.scala:142-163`).
fn stop_with_two_unstashes(kind: Kind) {
  let stage = Stage::new(kind, false);
  stage.begin_write(false);
  stage.ask_for_unstashes(true);
  assert_eq!(stage.notes.dropped(Owner::Unstash), 0, "both unstashes wait for the write");
  stage.stop();
  assert_eq!(stage.notes.dropped(Owner::Unstash), 2, "every unstash goes once");
  assert_stopped(&stage, 1);
}

fn restart_with_two_unstashes(kind: Kind) {
  let stage = Stage::new(kind, false);
  stage.begin_write(false);
  stage.ask_for_unstashes(true);
  stage.fail();
  assert_eq!(stage.notes.dropped(Owner::Unstash), 2, "every unstash goes once");
  assert_restarted(&stage);
}

/// The unstashes belong to the incarnation, so they do not wait for the restart as the commands do.
fn back_off_with_two_unstashes(kind: Kind) {
  let stage = Stage::new(kind, true);
  stage.begin_write(false);
  stage.ask_for_unstashes(true);
  stage.fail();
  assert_eq!(stage.notes.dropped(Owner::Unstash), 2, "every unstash goes once");
  assert!(!stage.waits_for_store(), "the actor waits");
  stage.stop();
  assert_stopped(&stage, 0);
}

/// The aggregate asks for unstashes as its message adapter fails, and leaves the signal unhandled. The
/// actor goes on (`ActorAdapter.scala:202-215,224-231`).
fn go_on_after_an_unhandled_signal(kind: Kind) {
  let stage = Stage::new(kind, false);
  stage.begin_write(false);
  stage.ask_for_unstashes(false);
  assert_eq!(stage.notes.dropped(Owner::Unstash), 2, "every unstash goes once");
  assert_eq!((stage.pre_restarts(), stage.parent_told()), (0, 0), "the incarnation lives on");
  assert!(stage.waits_for_store(), "the write is still open");
  stage.stop();
  assert_stopped(&stage, 1);
}

/// An unstash whose last message has gone fails nobody (`StashManagement.scala:77-105`).
fn go_on_after_used_up_unstashes(kind: Kind) {
  let stage = Stage::new(kind, false);
  stage.begin_write(true);
  assert_eq!(stage.notes.dropped(Owner::Unstash), 2, "every unstash goes once");
  assert_eq!((stage.pre_restarts(), stage.parent_told()), (0, 0), "the incarnation lives on");
}

fn quit_with_two_unstashes(kind: Kind, clears_stash: bool) {
  let stage = Stage::new(kind, false);
  stage.quit(clears_stash);
  assert_eq!(stage.notes.dropped(Owner::Unstash), 2, "every unstash goes once");
  assert_eq!(stage.pre_restarts(), 0, "no panic fails the actor");
  assert_stopped(&stage, 1);
}

#[test]
fn event_sourced_stops_with_two_unstashes() {
  in_a_child_process("event_sourced_stops_with_two_unstashes", || stop_with_two_unstashes(Kind::EventSourced));
}

#[test]
fn event_sourced_restarts_with_two_unstashes() {
  in_a_child_process("event_sourced_restarts_with_two_unstashes", || restart_with_two_unstashes(Kind::EventSourced));
}

#[test]
fn event_sourced_backs_off_with_two_unstashes() {
  in_a_child_process("event_sourced_backs_off_with_two_unstashes", || back_off_with_two_unstashes(Kind::EventSourced));
}

#[test]
fn event_sourced_goes_on_after_an_unhandled_signal() {
  in_a_child_process("event_sourced_goes_on_after_an_unhandled_signal", || {
    go_on_after_an_unhandled_signal(Kind::EventSourced)
  });
}

#[test]
fn event_sourced_goes_on_after_used_up_unstashes() {
  in_a_child_process("event_sourced_goes_on_after_used_up_unstashes", || {
    go_on_after_used_up_unstashes(Kind::EventSourced)
  });
}

#[test]
fn event_sourced_quits_with_two_unstashes() {
  in_a_child_process("event_sourced_quits_with_two_unstashes", || quit_with_two_unstashes(Kind::EventSourced, false));
}

#[test]
fn event_sourced_quits_with_two_unstashes_of_a_cleared_stash() {
  in_a_child_process("event_sourced_quits_with_two_unstashes_of_a_cleared_stash", || {
    quit_with_two_unstashes(Kind::EventSourced, true)
  });
}

#[test]
fn state_sourced_stops_with_two_unstashes() {
  in_a_child_process("state_sourced_stops_with_two_unstashes", || stop_with_two_unstashes(Kind::StateSourced));
}

#[test]
fn state_sourced_restarts_with_two_unstashes() {
  in_a_child_process("state_sourced_restarts_with_two_unstashes", || restart_with_two_unstashes(Kind::StateSourced));
}

#[test]
fn state_sourced_backs_off_with_two_unstashes() {
  in_a_child_process("state_sourced_backs_off_with_two_unstashes", || back_off_with_two_unstashes(Kind::StateSourced));
}

#[test]
fn state_sourced_goes_on_after_an_unhandled_signal() {
  in_a_child_process("state_sourced_goes_on_after_an_unhandled_signal", || {
    go_on_after_an_unhandled_signal(Kind::StateSourced)
  });
}

#[test]
fn state_sourced_goes_on_after_used_up_unstashes() {
  in_a_child_process("state_sourced_goes_on_after_used_up_unstashes", || {
    go_on_after_used_up_unstashes(Kind::StateSourced)
  });
}

#[test]
fn state_sourced_quits_with_two_unstashes() {
  in_a_child_process("state_sourced_quits_with_two_unstashes", || quit_with_two_unstashes(Kind::StateSourced, false));
}

#[test]
fn state_sourced_quits_with_two_unstashes_of_a_cleared_stash() {
  in_a_child_process("state_sourced_quits_with_two_unstashes_of_a_cleared_stash", || {
    quit_with_two_unstashes(Kind::StateSourced, true)
  });
}
