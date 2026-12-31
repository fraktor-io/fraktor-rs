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

//! What a typed actor leaves behind when it ends, if the drops of the values panic (#3899).
//!
//! A second panic while the first one unwinds would abort the process. So every case runs in a
//! child process of this binary, whose end is part of the check. Pekko leaves such values to the
//! garbage collector, and no failure keeps the end of an actor from its parent there
//! (`dungeon/FaultHandling.scala:247-276`).
//!
//! `replay` compares the same actor with `typed_leftover_drop_boundary.qnt`, and beside it the
//! actors of the typed kernel that keep messages of the user (`owners`). `test_kit` checks what a
//! `BehaviorTestKit` leaves behind (#3948), and `expected_effect` the effect that it takes out for an
//! assertion (#3993).

mod expected_effect;
mod owners;
mod replay;
mod replay_trail;
mod set_aside;
mod stage;
mod test_kit;

use std::env;
use std::process::Command;

use owners::{backing_off, hasty_user_of_a_group, restarting};
use set_aside::{asking_an_effector, StartingGuardian};
use stage::{Holder, Notes, Order, Stage};

const IN_CHILD: &str = "FRAKTOR_TYPED_LEFTOVER_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

fn assert_ended(stage: &Stage, holders: &[Holder]) {
  for holder in holders {
    assert_eq!(stage.dropped(*holder), 2, "{holder:?}: every value goes once");
  }
  assert!(stage.parent_is_told(), "`Terminated` arrives");
  assert!(stage.others_run(), "the system goes on");
}

fn end_with(holders: &[Holder]) {
  let stage = Stage::new();
  holders.iter().for_each(|holder| stage.order(Order::Hold(*holder)));
  stage.order(Order::End);
  assert_ended(&stage, holders);
}

#[test]
fn messages_in_the_mailbox() {
  in_a_child_process("messages_in_the_mailbox", || end_with(&[Holder::Mailbox]));
}

#[test]
fn messages_in_a_stash_buffer() {
  in_a_child_process("messages_in_a_stash_buffer", || end_with(&[Holder::Stash]));
}

#[test]
fn values_of_message_adapters() {
  in_a_child_process("values_of_message_adapters", || end_with(&[Holder::Adapters]));
}

#[test]
fn messages_of_timers() {
  in_a_child_process("messages_of_timers", || end_with(&[Holder::Timers]));
}

#[test]
fn values_in_every_container_of_one_actor() {
  in_a_child_process("values_in_every_container_of_one_actor", || {
    end_with(&[Holder::Mailbox, Holder::Stash, Holder::Adapters, Holder::Timers]);
  });
}

#[test]
fn messages_that_wait_for_a_restart() {
  in_a_child_process("messages_that_wait_for_a_restart", || {
    let notes = Notes::default();
    let stage = Stage::with_target(notes.clone(), backing_off);
    stage.order(Order::Hold(Holder::Stash));
    notes.values(Holder::Stash).into_iter().for_each(|value| stage.order(Order::Keep(value)));
    assert_eq!(stage.dropped(Holder::Stash), 0, "the messages wait for the restart");
    stage.order(Order::StopTarget);
    assert_ended(&stage, &[Holder::Stash]);
  });
}

#[test]
fn messages_that_wait_for_the_routees_of_a_group() {
  in_a_child_process("messages_that_wait_for_the_routees_of_a_group", || {
    let notes = Notes::default();
    let user = notes.clone();
    assert_ended(&Stage::with_target(notes, move || hasty_user_of_a_group(&user, Holder::Stash)), &[Holder::Stash]);
  });
}

/// The messages behind one that stops the restarted actor go to the dead letters, where the first
/// drop panics. In Pekko nothing fails there. Its supervisor would restart the actor for a failure
/// of `unstashAll` (`Supervision.scala:411-424`), and here the actor fails. So only the drops are
/// checked, and the replay leaves this end out.
#[test]
fn messages_behind_the_stop_of_a_restarted_actor() {
  in_a_child_process("messages_behind_the_stop_of_a_restarted_actor", || {
    let notes = Notes::default();
    let stage = Stage::with_target(notes.clone(), restarting);
    [Order::Hold(Holder::Stash), Order::End].into_iter().for_each(|order| stage.parent.tell(order));
    notes.values(Holder::Stash).into_iter().for_each(|value| stage.parent.tell(Order::Keep(value)));
    stage.run();
    assert_eq!(stage.dropped(Holder::Stash), 2, "every message goes once");
    assert!(stage.others_run(), "the system goes on");
  });
}

/// `StashBuffer.clear` fails nobody (`StashBufferImpl.scala:93-98`), so the actor goes on.
#[test]
fn messages_of_a_buffer_that_is_cleared() {
  in_a_child_process("messages_of_a_buffer_that_is_cleared", || {
    let stage = Stage::new();
    stage.order(Order::Hold(Holder::Stash));
    stage.order(Order::Clear);
    assert_eq!(stage.dropped(Holder::Stash), 2, "every message goes once");
    assert!(!stage.parent_is_told(), "the actor goes on");
    stage.order(Order::End);
    assert_ended(&stage, &[Holder::Stash]);
  });
}

#[test]
fn unstashes_that_no_effector_takes() {
  in_a_child_process("unstashes_that_no_effector_takes", || {
    let notes = Notes::default();
    let of_target = notes.clone();
    let stage = Stage::with_target(notes, move || asking_an_effector(&of_target));
    stage.order(Order::Hold(Holder::Effector));
    stage.order(Order::End);
    assert_ended(&stage, &[Holder::Effector]);
    assert_eq!(stage.errors(), 0, "no drop is an `Error`");
  });
}

/// The guardian fails at the first message that it held back for the start of its system.
#[test]
fn early_messages_of_a_guardian_that_fails() {
  in_a_child_process("early_messages_of_a_guardian_that_fails", || {
    let notes = Notes::default();
    let guardian = StartingGuardian::new(&notes, Holder::Guardian);
    assert_eq!(notes.dropped(Holder::Guardian), 0, "the messages wait for the start");
    assert!(guardian.fails(), "the system ends with its guardian");
    assert_eq!(notes.dropped(Holder::Guardian), 2, "every message goes once");
  });
}
