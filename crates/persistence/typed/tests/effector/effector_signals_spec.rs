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

//! When an aggregate observes that an actor it watches has stopped.
//!
//! Pekko hands a signal to the handler at once, also during a write (`Running.scala:882-890`).

use fraktor_actor_typed::{
  behavior::{poison_pill::PoisonPill, Behaviors},
  context::ActorContext,
};

use crate::aggregate_fixture::{
  lost_commands, plain, recovering, resuming, run_until_idle, stopping, Answer, Command, Fixture, Kind, Reaction, Wrap,
};

#[test]
fn should_react_to_a_signal_before_the_write_ends_in_any_way() {
  // `None` is a journal that never answers.
  let ends = [
    (None, &[] as &[&str]),
    (Some(Answer::Accept), &["fired 1"]),
    (Some(Answer::Reject), &[]),
    (Some(Answer::Fail), &[]),
    (Some(Answer::Panic), &[]),
  ];
  for (end, rest) in ends {
    let fixture = Fixture::watching("SignalDuringWrite", &[Reaction::Note, Reaction::Note]);
    let aggregate = fixture.spawn();
    fixture.answer(Answer::Accept);
    fixture.stop_watched(0);
    fixture.send(&aggregate, Kind::Persist, 1);
    fixture.stop_watched(1);
    assert_eq!(fixture.take_log(), ["noted 0", "handled 1", "noted 0"], "{end:?}");
    if let Some(end) = end {
      fixture.answer(end);
    }
    assert_eq!(fixture.take_log(), rest, "{end:?}");
  }
}

#[test]
fn should_react_to_a_signal_while_a_poison_pill_waits() {
  let fixture = Fixture::watching("SignalAfterPoisonPill", &[Reaction::Note]);
  let aggregate = fixture.spawn();
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Persist, 1);
  aggregate.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
  run_until_idle(&fixture.kit);
  fixture.stop_watched(0);
  assert_eq!(fixture.take_log(), ["handled 1", "noted 0"]);
  assert!(!fixture.has_stopped(&aggregate));
  fixture.answer(Answer::Accept);
  assert_eq!(fixture.take_log(), ["fired 1"]);
  assert!(fixture.has_stopped(&aggregate));
}

#[test]
fn should_fail_when_a_signal_returns_another_behavior_at_any_time() {
  for wrap in [plain, resuming as Wrap] {
    for during_write in [false, true] {
      let fixture = Fixture::watching("SignalSwitches", &[Reaction::Switch]);
      let (aggregate, ends) = fixture.spawn_child(wrap, plain);
      fixture.answer(Answer::Accept);
      if during_write {
        fixture.send(&aggregate, Kind::Persist, 1);
      }
      fixture.stop_watched(0);
      assert!(fixture.has_stopped(&aggregate), "during a write: {during_write}");
      let ends = ends.lock().expect("ends");
      assert!(ends.len() == 1 && ends[0].starts_with("failed: ") && ends[0].contains("events"), "{ends:?}");
    }
  }
}

#[test]
fn should_stop_after_the_write_and_the_waiting_commands_when_a_signal_returns_stopped() {
  let fixture = Fixture::watching("SignalStops", &[Reaction::Stop, Reaction::Note]);
  let lost = lost_commands(&fixture.kit);
  let aggregate = fixture.spawn();
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Persist, 1);
  fixture.send(&aggregate, Kind::Persist, 2);
  fixture.stop_watched(0);
  fixture.send(&aggregate, Kind::Read, 3);
  fixture.stop_watched(1);
  assert_eq!(fixture.take_log(), ["handled 1", "stopping 0", "noted 0"]);
  fixture.answer(Answer::Accept);
  assert_eq!(fixture.take_log(), ["fired 1", "handled 2"]);
  assert!(!fixture.has_stopped(&aggregate));
  fixture.answer(Answer::Accept);
  assert_eq!(fixture.take_log(), ["fired 2"]);
  assert!(fixture.has_stopped(&aggregate));
  assert_eq!(*lost.lock().expect("lost"), ["unhandled"]);
}

#[test]
fn should_end_at_once_during_a_write_when_a_termination_is_unhandled() {
  let fixture = Fixture::watching("DeathPact", &[Reaction::Ignore]);
  let lost = lost_commands(&fixture.kit);
  let handles = fixture.journal.handles();
  let aggregate = fixture.spawn_unsupervised();
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Persist, 1);
  fixture.send(&aggregate, Kind::Read, 2);
  fixture.stop_watched(0);
  assert!(fixture.has_stopped(&aggregate));
  // The late answer of the journal reaches nobody.
  fixture.answer(Answer::Accept);
  assert_eq!(fixture.take_log(), ["handled 1"]);
  assert!(lost.lock().expect("lost").is_empty());
  assert!(fixture.journal.handles() <= handles + 1, "the store actor keeps its journal");
}

#[test]
fn should_fail_at_once_during_a_write_when_the_supervisor_inside_stops_on_a_failing_signal() {
  let fixture = Fixture::watching("SignalFails", &[Reaction::Crash]);
  let (aggregate, ends) = fixture.spawn_child(stopping, plain);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Persist, 1);
  fixture.send(&aggregate, Kind::Read, 2);
  fixture.stop_watched(0);
  assert!(fixture.has_stopped(&aggregate));
  assert_eq!(*ends.lock().expect("ends"), ["failed: a failing signal handler"]);
  // The late answer neither runs the continuation nor lets the waiting command through.
  fixture.answer(Answer::Accept);
  assert_eq!(fixture.take_log(), ["handled 1", "crashing 0"]);
  assert_eq!(ends.lock().expect("ends").len(), 1);
}

#[test]
fn should_hand_a_signal_of_the_recovery_to_the_first_behavior_before_the_commands() {
  // The aggregate watches the ended actor again when it has recovered, so it hears of the end twice.
  for (reaction, expected) in [
    (Reaction::Note, &["noted 0", "handled 1", "handled 2", "noted 0"] as &[&str]),
    (Reaction::Stop, &["stopping 0", "handled 1", "handled 2"]),
  ] {
    let fixture = Fixture::watching("SignalDuringRecovery", &[reaction]);
    let recovering = recovering(&fixture.journal, &fixture.log, &fixture.watched);
    let watched = fixture.watched[0].0.clone();
    let aggregate = fixture.kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<Command>| {
      ctx.watch(&watched);
      recovering.clone()
    }));
    run_until_idle(&fixture.kit);
    fixture.send(&aggregate, Kind::Read, 1);
    fixture.send(&aggregate, Kind::Read, 2);
    fixture.stop_watched(0);
    assert!(fixture.take_log().is_empty());
    fixture.answer(Answer::Accept);
    assert_eq!(fixture.take_log(), expected);
    assert_eq!(fixture.has_stopped(&aggregate), reaction == Reaction::Stop);
  }
}
