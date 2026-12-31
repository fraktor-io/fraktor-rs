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

//! The end of a persistent aggregate, if the drop of each value in its closures and adapters panics
//! (#3949).
//!
//! A second panic while the first one unwinds would abort the process. So every case runs in a child
//! process of this binary, whose end is part of the check. Pekko leaves the functions of a behavior to
//! the garbage collector (`EventSourcedBehaviorImpl.scala:100-124`, `DurableStateBehaviorImpl.scala:70-84`),
//! and no failure keeps the end of an actor from its parent and its watchers
//! (`dungeon/FaultHandling.scala:247-276`).

use std::env;
use std::panic::{self, AssertUnwindSafe};
use std::process::Command;

use super::stage::{
  blank_event_behavior, blank_event_config, blank_state_behavior, blank_state_config, event_behavior, event_config,
  state_behavior, state_config, with_other_event_parts, with_other_parts, with_other_state_parts, Kind, Notes, Part,
  Stage,
};
use crate::state_sourced_effector::HeldStore;

const IN_CHILD: &str = "FRAKTOR_CLOSURE_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("closure_drop::child_process_test::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

fn assert_each_goes_once(notes: &Notes, parts: &[Part]) {
  let dropped = notes.dropped();
  for part in parts {
    assert_eq!(dropped.iter().filter(|dropped| *dropped == part).count(), 1, "{part:?} goes once: {dropped:?}");
  }
  assert_eq!(dropped.len(), parts.len(), "no other value goes: {dropped:?}");
}

/// The actor is the last owner of the behavior.
fn stop_the_last_owner(kind: Kind, armed: &[Part]) {
  let mut stage = Stage::new(kind);
  stage.start();
  stage.release();
  assert_each_goes_once(&stage.notes, &[]);
  stage.notes.arm(armed);
  stage.stop();
  assert_eq!(stage.post_stops(), 1, "the signal handler sees `PostStop`");
  assert_eq!((stage.parent_told(), stage.watcher_told()), (1, 1), "the parent and the watcher get `Terminated`");
  assert_each_goes_once(&stage.notes, kind.parts());
  assert_eq!(stage.errors(), 0, "nobody hears of the panics");
  assert!(stage.others_run(), "the system goes on");
}

#[test]
fn an_event_sourced_effector_stops() {
  in_a_child_process("an_event_sourced_effector_stops", || {
    stop_the_last_owner(Kind::EventEffector, Kind::EventEffector.parts())
  });
}

#[test]
fn a_state_sourced_effector_stops() {
  in_a_child_process("a_state_sourced_effector_stops", || {
    stop_the_last_owner(Kind::StateEffector, Kind::StateEffector.parts())
  });
}

#[test]
fn an_event_sourced_behavior_stops() {
  in_a_child_process("an_event_sourced_behavior_stops", || {
    stop_the_last_owner(Kind::EventBehavior, Kind::EventBehavior.parts())
  });
}

#[test]
fn a_durable_state_behavior_stops() {
  in_a_child_process("a_durable_state_behavior_stops", || {
    stop_the_last_owner(Kind::StateBehavior, Kind::StateBehavior.parts())
  });
}

/// One value alone cannot abort. Its panic must not fail anybody either.
#[test]
fn one_value_of_a_running_aggregate() {
  in_a_child_process("one_value_of_a_running_aggregate", || {
    for kind in [Kind::EventEffector, Kind::StateEffector, Kind::EventBehavior, Kind::StateBehavior] {
      kind.parts().iter().for_each(|part| stop_the_last_owner(kind, &[*part]));
    }
  });
}

/// A restart keeps the behavior, whose values go with the actor.
fn restart_and_stop(kind: Kind) {
  let mut stage = Stage::new(kind);
  stage.start();
  stage.release();
  stage.notes.arm(kind.parts());
  stage.fail();
  assert_eq!(stage.pre_restarts(), 1, "the signal handler sees `PreRestart`");
  assert_each_goes_once(&stage.notes, &[]);
  stage.stop();
  assert_eq!((stage.parent_told(), stage.watcher_told()), (1, 1), "the parent and the watcher get `Terminated`");
  assert_each_goes_once(&stage.notes, kind.parts());
  assert!(stage.others_run(), "the system goes on");
}

#[test]
fn an_event_sourced_behavior_restarts_and_stops() {
  in_a_child_process("an_event_sourced_behavior_restarts_and_stops", || restart_and_stop(Kind::EventBehavior));
}

#[test]
fn a_durable_state_behavior_restarts_and_stops() {
  in_a_child_process("a_durable_state_behavior_restarts_and_stops", || restart_and_stop(Kind::StateBehavior));
}

/// Nobody starts the behavior.
fn release_unused(kind: Kind) {
  let mut stage = Stage::new(kind);
  stage.notes.arm(kind.parts());
  stage.release();
  assert_each_goes_once(&stage.notes, kind.parts());
  assert!(stage.others_run(), "the system goes on");
}

#[test]
fn an_event_sourced_effector_that_nobody_starts() {
  in_a_child_process("an_event_sourced_effector_that_nobody_starts", || release_unused(Kind::EventEffector));
}

#[test]
fn a_state_sourced_effector_that_nobody_starts() {
  in_a_child_process("a_state_sourced_effector_that_nobody_starts", || release_unused(Kind::StateEffector));
}

/// The parts of a configuration alone, which has no command handler.
fn without_commands(kind: Kind) -> Vec<Part> {
  kind.parts().iter().copied().filter(|part| *part != Part::Commands).collect()
}

#[test]
fn an_event_sourced_configuration() {
  in_a_child_process("an_event_sourced_configuration", || {
    let (notes, parts) = (Notes::default(), without_commands(Kind::EventEffector));
    let config = event_config(&notes);
    notes.arm(&parts);
    drop(config);
    assert_each_goes_once(&notes, &parts);
  });
}

#[test]
fn a_state_sourced_configuration() {
  in_a_child_process("a_state_sourced_configuration", || {
    let (notes, parts) = (Notes::default(), without_commands(Kind::StateEffector));
    let config = state_config(&notes, &HeldStore::default());
    notes.arm(&parts);
    drop(config);
    assert_each_goes_once(&notes, &parts);
  });
}

#[test]
fn descriptions_with_a_command_handler() {
  in_a_child_process("descriptions_with_a_command_handler", || {
    let (events, states) = (Notes::default(), Notes::default());
    let descriptions = (event_behavior(&events), state_behavior(&states, &HeldStore::default()));
    events.arm(Kind::EventBehavior.parts());
    states.arm(Kind::StateBehavior.parts());
    drop(descriptions);
    assert_each_goes_once(&events, Kind::EventBehavior.parts());
    assert_each_goes_once(&states, Kind::StateBehavior.parts());
  });
}

/// The builder drops what a later call replaces. `keeps` names the parts that nobody replaces.
fn assert_replaced(notes: &Notes, parts: &[Part], keeps: &[Part]) {
  let replaced: Vec<_> = parts.iter().copied().filter(|part| !keeps.contains(part)).collect();
  assert_each_goes_once(notes, &replaced);
}

#[test]
fn functions_that_others_replace() {
  in_a_child_process("functions_that_others_replace", || {
    let (notes, parts) = (Notes::default(), without_commands(Kind::EventEffector));
    let config = event_config(&notes);
    notes.arm(&parts);
    let config = with_other_event_parts(config);
    assert_replaced(&notes, &parts, &[Part::InitialState, Part::EventHandler, Part::EventAdapter]);
    drop(config);
    assert_each_goes_once(&notes, &parts);

    let (notes, parts) = (Notes::default(), without_commands(Kind::StateEffector));
    let config = state_config(&notes, &HeldStore::default());
    notes.arm(&parts);
    let config = with_other_state_parts(config);
    assert_replaced(&notes, &parts, &[Part::InitialState, Part::SnapshotAdapter]);
    drop(config);
    assert_each_goes_once(&notes, &parts);
  });
}

#[test]
fn parts_of_descriptions_that_others_replace() {
  in_a_child_process("parts_of_descriptions_that_others_replace", || {
    let (events, states) = (Notes::default(), Notes::default());
    let (event_sourced, durable) = (event_behavior(&events), state_behavior(&states, &HeldStore::default()));
    events.arm(Kind::EventBehavior.parts());
    states.arm(Kind::StateBehavior.parts());
    let descriptions = with_other_parts(event_sourced, durable);
    assert_each_goes_once(&events, &[Part::EventAdapter, Part::SnapshotAdapter, Part::SignalHandler]);
    assert_each_goes_once(&states, &[Part::SnapshotAdapter, Part::SignalHandler]);
    drop(descriptions);
    assert_each_goes_once(&events, Kind::EventBehavior.parts());
    assert_each_goes_once(&states, Kind::StateBehavior.parts());
  });
}

/// A blank ID panics (`PersistenceId.scala:159-160`), and that panic drops what the user gave already.
fn refuse<C>(parts: &[Part], describe: impl FnOnce(&Notes) -> C) {
  let notes = Notes::default();
  notes.arm(parts);
  let refused = panic::catch_unwind(AssertUnwindSafe(|| drop(describe(&notes)))).expect_err("the ID is blank");
  assert_eq!(refused.downcast_ref::<&str>(), Some(&"persistenceId must not be empty"));
  assert_eq!(notes.dropped().len(), parts.len(), "each value goes once: {:?}", notes.dropped());
}

#[test]
fn a_blank_id() {
  in_a_child_process("a_blank_id", || {
    refuse(&[Part::InitialState, Part::EventHandler, Part::EventAdapter], blank_event_config);
    refuse(&[Part::InitialState, Part::SnapshotAdapter], blank_state_config);
    refuse(&[Part::EventHandler, Part::Commands], blank_event_behavior);
    refuse(&[Part::Commands], blank_state_behavior);
  });
}
