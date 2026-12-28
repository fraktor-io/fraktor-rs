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
//! Pekko hands a signal to the handler at once during recovery (`ReplayingEvents.scala:122-129`)
//! and during a write (`Running.scala:882-890`).

use std::marker::PhantomData;

use fraktor_actor_typed_kernel::{
  adapter::typed::TypedActorRefOps,
  behavior::{poison_pill::PoisonPill, Behaviors, Signal},
  context::ActorContext,
};
use fraktor_persistence_typed_kernel::{signal::EffectorSignal, EventSourcedEffector};

use crate::aggregate_fixture::{
  aggregate, config, lost_commands, note, plain, resuming, run_until_idle, stopping, test_kit_with_journal, Answer,
  Command, Event, Fixture, HeldJournal, Kind, Log, Reaction, Tools, Wrap,
};

#[test]
fn should_react_to_a_signal_before_the_write_ends_in_any_way() {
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

/// Pekko keeps a `PoisonPill` from the signal handler (`Running.scala:287-294, 882-886`).
#[test]
fn should_stop_at_a_poison_pill_whatever_the_signal_handler_returns() {
  for during_write in [false, true] {
    let (journal, log) = (HeldJournal::default(), Log::default());
    let kit = test_kit_with_journal("PoisonPillHandler", &journal);
    let notes = log.clone();
    let aggregate = kit.spawn(EventSourcedEffector::behavior(config(), move |_, _, effector| {
      let notes = notes.clone();
      Ok(Behaviors::try_receive_with_signal(
        move |ctx: &mut dyn ActorContext<()>, ()| {
          effector.persist_event(ctx, Event(1, PhantomData), |_, _| Ok(Behaviors::same()))
        },
        move |_: &mut dyn ActorContext<()>, signal: &Signal| {
          note(&notes, &format!("{signal:?}"), 0);
          Ok(Behaviors::same())
        },
      ))
    }));
    run_until_idle(&kit);
    journal.answer(Answer::Accept);
    if during_write {
      aggregate.tell(());
    }
    run_until_idle(&kit);
    aggregate.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
    run_until_idle(&kit);
    if during_write {
      journal.answer(Answer::Accept);
      run_until_idle(&kit);
    }
    let classic = aggregate.to_classic().expect("a classic reference");
    assert!(kit.system().classic().is_actor_terminated(&classic), "during a write: {during_write}");
    let seen: Vec<_> = log.entries.lock().expect("log").iter().map(|entry| entry.what.clone()).collect();
    assert_eq!(seen, ["PostStop"], "during a write: {during_write}");
    assert_eq!(journal.stored_ids().len(), usize::from(during_write));
  }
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
  let aggregate = fixture.spawn_unsupervised();
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Persist, 1);
  fixture.send(&aggregate, Kind::Read, 2);
  fixture.stop_watched(0);
  assert!(fixture.has_stopped(&aggregate));
  fixture.answer(Answer::Accept);
  assert_eq!(fixture.take_log(), ["handled 1"]);
  assert!(lost.lock().expect("lost").is_empty());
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
  fixture.answer(Answer::Accept);
  assert_eq!(fixture.take_log(), ["handled 1", "crashing 0"]);
  assert_eq!(ends.lock().expect("ends").len(), 1);
}

/// Pekko hands signals to the signal handler immediately during recovery (`ReplayingEvents.scala:122-129`, `#2513`).
#[test]
fn should_deliver_signal_at_once_during_recovery_and_fail_immediately_when_unhandled() {
  // Handled during recovery: observed BEFORE recovery completes.
  let fixture = Fixture::watching("SignalDuringRecoveryHandled", &[Reaction::Note]);
  let watched = fixture.watched[0].0.clone();
  let signal_log = fixture.log.clone();
  let configured = config().with_signal_handler(move |_, signal| match signal {
    | EffectorSignal::Actor(actor_sig) if actor_sig.terminated().is_some() => {
      note(&signal_log, "recovery_signal", 0);
      Ok(true)
    },
    | _ => Ok(false),
  });
  let log = fixture.log.clone();
  let watched_list = fixture.watched.clone();
  let recovering = EventSourcedEffector::behavior(configured, move |_, _, effector| {
    Ok(aggregate(Tools::new(effector, log.clone(), watched_list.clone())))
  });
  let actor = fixture.kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<Command>| {
    ctx.watch(&watched);
    recovering.clone()
  }));
  run_until_idle(&fixture.kit);
  fixture.send(&actor, Kind::Read, 1);
  fixture.stop_watched(0);
  // Signal was delivered BEFORE recovery completed!
  assert_eq!(fixture.take_log(), ["recovery_signal 0"]);
  fixture.answer(Answer::Accept);
  assert_eq!(fixture.take_log(), ["handled 1"]);

  // Unhandled Terminated during recovery: triggers death pact immediately BEFORE recovery finishes.
  let fixture2 = Fixture::watching("SignalDuringRecoveryDeathPact", &[Reaction::Ignore]);
  let watched2 = fixture2.watched[0].0.clone();
  let log2 = fixture2.log.clone();
  let watched_list2 = fixture2.watched.clone();
  let recovering2 = EventSourcedEffector::behavior(config(), move |_, _, effector| {
    Ok(aggregate(Tools::new(effector, log2.clone(), watched_list2.clone())))
  });
  let actor2 = fixture2.kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<Command>| {
    ctx.watch(&watched2);
    recovering2.clone()
  }));
  run_until_idle(&fixture2.kit);
  fixture2.stop_watched(0);
  assert!(fixture2.has_stopped(&actor2));
}
