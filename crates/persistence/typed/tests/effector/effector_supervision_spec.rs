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

//! Supervisors inside and around the effector, and the state after they acted.
//!
//! Pekko has no supervisor inside a persistent actor. Its nearest rules are that a restart recovers
//! from the journal again (`EventSourcedBehaviorImpl.scala:190-253`, `Supervision.scala:396-417`), and
//! that the children it stops never include the journal, a system actor (`Supervision.scala:425-432`,
//! `Persistence.scala:362-424`). The effector refuses a restart inside it until it can recover (#2533).

use std::{marker::PhantomData, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{poison_pill::PoisonPill, Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_persistence_typed::EventSourcedEffector;
use fraktor_testkit_typed::ManualTime;

use crate::aggregate_fixture::{
  config, lost_commands, note, plain, recovering_in, restarting, resuming, run_until_idle, single_threaded_kit,
  single_threaded_kit_with, stopping, supervised, Answer, Command, Event, Fixture, HeldJournal, Kind, Reaction,
  Restartable, Wrap,
};

const BACKOFF: Duration = Duration::from_secs(1);

fn backing_off(aggregate: Behavior<Command>) -> Behavior<Command> {
  Behaviors::supervise(aggregate).on_failure_any(SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0))
}

fn poison(fixture: &Fixture, aggregate: &ActorRef<Command>) {
  aggregate.clone().unsafe_upcast::<PoisonPill>().tell(PoisonPill);
  run_until_idle(&fixture.kit);
}

/// The outer supervisor handles the failure that the refused restart leaves.
fn restarting_inside_resume(aggregate: Behavior<Command>) -> Behavior<Command> {
  let restarting: Behavior<Command> =
    Behaviors::supervise(aggregate).on_failure::<Restartable>(SupervisorStrategy::restart());
  resuming(restarting)
}

#[test]
fn should_fail_when_a_supervisor_inside_the_effector_wants_to_restart() {
  let cases: [(&str, Wrap, Option<Kind>, &str); 7] = [
    ("restart", restarting, Some(Kind::FailRestart), "a restartable failure"),
    ("restart", restarting, Some(Kind::Panic), "a panicking handler"),
    ("restart after a signal", restarting, None, "a failing signal handler"),
    ("backoff", backing_off, Some(Kind::FailRestart), "a restartable failure"),
    ("backoff after a signal", backing_off, None, "a failing signal handler"),
    ("restart that keeps the children", supervised, Some(Kind::FailRestart), "a restartable failure"),
    (
      "restart inside a resume",
      restarting_inside_resume,
      Some(Kind::FailRestart),
      "another supervisor handled the failure",
    ),
  ];
  for (case, inside, command, cause) in cases {
    let fixture = Fixture::watching("RestartInside", &[Reaction::Crash]);
    let (aggregate, ends) = fixture.spawn_child(inside, plain);
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Persist, 1);
    fixture.answer(Answer::Accept);
    fixture.take_log();
    match command {
      | Some(kind) => fixture.send(&aggregate, kind, 2),
      | None => fixture.stop_watched(0),
    }
    assert!(fixture.has_stopped(&aggregate), "{case}");
    let ends = ends.lock().expect("ends");
    assert!(ends.len() == 1 && ends[0].contains("cannot restart the aggregate yet"), "{case}: {ends:?}");
    assert!(ends[0].ends_with(cause), "{case}: {ends:?}");
    assert_eq!(fixture.take_log().len(), 1, "{case}: the behavior handles nothing after its failure");
  }
}

#[test]
fn should_fail_when_a_supervisor_that_a_callback_returned_wants_to_restart() {
  let fixture = Fixture::new("RestartInsideLater");
  let (aggregate, ends) = fixture.spawn_child(plain, plain);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::PersistSupervised, 1);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Persist, 2);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::FailResume, 3);
  assert_eq!(fixture.held(), [1, 2]);
  fixture.send(&aggregate, Kind::FailRestart, 4);
  assert!(ends.lock().expect("ends")[0].contains("cannot restart the aggregate yet"));
}

/// The effector cannot look inside `transform_messages`, but the supervisor in there still asks.
#[test]
fn should_fail_when_a_supervisor_inside_transform_messages_wants_to_restart() {
  struct Inner;
  let transformed: Wrap = |_| {
    let failing = Behaviors::try_receive_with_signal(
      |_: &mut dyn ActorContext<Inner>, _: Inner| Err(ActorError::message("a failing handler")),
      |_: &mut dyn ActorContext<Inner>, signal: &Signal| match signal.terminated() {
        | Some(_) => Err(ActorError::message("a failing signal handler")),
        | None => Ok(Behaviors::unhandled()),
      },
    );
    let restarting: Behavior<Inner> = Behaviors::supervise(failing).on_failure_any(SupervisorStrategy::restart());
    restarting.transform_messages(|_: Command| Some(Inner))
  };
  for by_signal in [false, true] {
    let fixture = Fixture::watching("RestartInsideTransform", &[Reaction::Note]);
    let (aggregate, ends) = fixture.spawn_child(transformed, plain);
    fixture.answer(Answer::Accept);
    if by_signal {
      fixture.stop_watched(0);
    } else {
      fixture.send(&aggregate, Kind::Read, 1);
    }
    let ends = ends.lock().expect("ends");
    assert!(ends.len() == 1 && ends[0].contains("cannot restart the aggregate yet"), "{by_signal}: {ends:?}");
  }
}

/// A supervisor around the effector resumes, so the aggregate stays alive for a late restart.
#[test]
fn should_never_restart_when_the_backoff_of_a_refused_restart_has_passed() {
  let fixture = Fixture::over(single_threaded_kit_with("RefusedBackoff", ManualTime::config()), &[]);
  let time = ManualTime::from_system(fixture.kit.system());
  let log = fixture.log.clone();
  let recovering = recovering_in(&fixture.journal, &fixture.log, &fixture.watched, move |aggregate| {
    let log = log.clone();
    backing_off(Behaviors::setup(move |_: &mut dyn ActorContext<Command>| {
      note(&log, "started", 0);
      aggregate.clone()
    }))
  });
  let aggregate = fixture.kit.spawn(resuming(recovering));
  run_until_idle(&fixture.kit);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Crash, 1);
  time.time_passes(BACKOFF * 10);
  run_until_idle(&fixture.kit);
  fixture.send(&aggregate, Kind::Read, 2);
  assert!(!fixture.has_stopped(&aggregate));
  assert_eq!(fixture.take_log(), ["started 0", "handled 1"]);
}

/// The effector refuses restarts only while it runs the aggregate, whatever way that ends.
#[test]
fn should_let_a_supervisor_around_the_effector_restart_after_any_failure() {
  for inside in [plain as Wrap, restarting] {
    for failure in [Kind::Crash, Kind::Panic, Kind::PersistThenFail] {
      let fixture = Fixture::new("RestartAround");
      let (aggregate, _) = fixture.spawn_child(inside, restarting);
      fixture.answer(Answer::Accept);
      fixture.send(&aggregate, Kind::Persist, 1);
      fixture.answer(Answer::Accept);
      let mut stored = vec![1];
      for id in [2, 3] {
        fixture.send(&aggregate, failure, id);
        if failure == Kind::PersistThenFail {
          fixture.answer(Answer::Accept);
          stored.push(id);
        }
        // The new store reads the journal.
        fixture.answer(Answer::Accept);
      }
      fixture.send(&aggregate, Kind::Read, 4);
      assert_eq!(fixture.held(), stored, "{failure:?}");
    }
  }
}

#[test]
fn should_keep_the_state_when_a_supervisor_resumes_after_a_handler_failed() {
  for (inside, around) in [(resuming as Wrap, plain as Wrap), (plain, resuming)] {
    let fixture = Fixture::watching("ResumeAfterHandler", &[Reaction::Crash]);
    let (aggregate, ends) = fixture.spawn_child(inside, around);
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Persist, 1);
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Crash, 2);
    fixture.send(&aggregate, Kind::Panic, 3);
    fixture.stop_watched(0);
    fixture.send(&aggregate, Kind::Persist, 4);
    assert_eq!(fixture.held(), [1]);
    fixture.answer(Answer::Accept);
    // The supervisor inside is still there after the writes.
    fixture.send(&aggregate, Kind::Crash, 5);
    fixture.send(&aggregate, Kind::Read, 6);
    assert_eq!(fixture.held(), [1, 4]);
    assert!(ends.lock().expect("ends").is_empty());
  }
}

/// Pekko applies the events to the state before a side effect can fail (`Running.scala:797-833,
/// 1009-1041`). Here the callback returns the new state, so without it the old state would go on.
#[test]
fn should_not_resume_after_a_callback_failed() {
  let fixture = Fixture::new("CallbackFailsInside");
  let (aggregate, ends) = fixture.spawn_child(resuming, plain);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::PersistThenFail, 1);
  fixture.send(&aggregate, Kind::Read, 2);
  fixture.answer(Answer::Accept);
  assert!(fixture.has_stopped(&aggregate));
  let ends = ends.lock().expect("ends");
  assert!(ends[0].contains("the callback of stored events failed") && ends[0].ends_with("a resumable failure"));
  assert_eq!(fixture.take_log(), ["handled 1", "fired 1"]);

  let fixture = Fixture::new("CallbackFailsAround");
  let (aggregate, _) = fixture.spawn_child(plain, resuming);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::PersistThenFail, 1);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Read, 2);
  assert!(!fixture.has_stopped(&aggregate));
  assert_eq!(fixture.take_log(), ["handled 1", "fired 1"]);
}

#[test]
fn should_give_the_failure_of_a_callback_to_the_supervisor_inside_the_effector() {
  let fixture = Fixture::new("CallbackStops");
  let (aggregate, ends) = fixture.spawn_child(stopping, plain);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::PersistThenFail, 1);
  fixture.answer(Answer::Accept);
  assert_eq!(*ends.lock().expect("ends"), ["failed: a resumable failure"]);
}

/// After a write, Pekko handles a command also when a `PoisonPill` waits, then one waiting command after
/// the other, and stops after the last (`Running.scala:268-277, 1020-1023`). Neither another `PoisonPill`
/// nor a signal goes on with the waiting commands (`Running.scala:287-294`).
#[test]
fn should_stop_after_a_waiting_command_failed_and_a_supervisor_around_the_effector_resumed() {
  for next in [Kind::Read, Kind::Persist] {
    for pills in [(true, false), (true, true), (false, true)] {
      let fixture = Fixture::watching("ResumeBeforeStop", &[Reaction::Note]);
      let lost = lost_commands(&fixture.kit);
      let (aggregate, _) = fixture.spawn_child(plain, resuming);
      fixture.answer(Answer::Accept);
      fixture.send(&aggregate, Kind::Persist, 1);
      fixture.send(&aggregate, Kind::FailResume, 2);
      fixture.send(&aggregate, Kind::Read, 3);
      if pills.0 {
        poison(&fixture, &aggregate);
        fixture.send(&aggregate, Kind::Read, 4);
      }
      fixture.answer(Answer::Accept);
      assert_eq!(fixture.take_log(), ["handled 1", "fired 1", "handled 2"], "{next:?}, {pills:?}");
      if pills.1 {
        poison(&fixture, &aggregate);
      }
      fixture.stop_watched(0);
      assert_eq!(fixture.take_log(), ["noted 0"], "{next:?}, {pills:?}");
      assert!(!fixture.has_stopped(&aggregate), "{next:?}, {pills:?}");
      fixture.send(&aggregate, next, 5);
      let mut rest = vec!["handled 5", "handled 3"];
      if next == Kind::Persist {
        fixture.answer(Answer::Accept);
        rest.insert(1, "fired 5");
      }
      assert_eq!(fixture.take_log(), rest, "{next:?}, {pills:?}");
      assert!(fixture.has_stopped(&aggregate), "{next:?}, {pills:?}");
      assert_eq!(lost.lock().expect("lost").len(), usize::from(pills.0), "{next:?}, {pills:?}");
    }
  }
}

/// A handler that returns `stopped` for a signal works as a `PoisonPill` does.
#[test]
fn should_keep_a_stop_by_a_signal_until_the_next_command_after_a_resume() {
  let fixture = Fixture::watching("ResumeBeforeSignalStop", &[Reaction::Stop]);
  let (aggregate, _) = fixture.spawn_child(plain, resuming);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Persist, 1);
  fixture.send(&aggregate, Kind::FailResume, 2);
  fixture.send(&aggregate, Kind::Read, 3);
  fixture.answer(Answer::Accept);
  fixture.stop_watched(0);
  assert_eq!(fixture.take_log(), ["handled 1", "fired 1", "handled 2", "stopping 0"]);
  assert!(!fixture.has_stopped(&aggregate));
  fixture.send(&aggregate, Kind::Read, 4);
  assert_eq!(fixture.take_log(), ["handled 4", "handled 3"]);
  assert!(fixture.has_stopped(&aggregate));
}

/// With no command left, a `PoisonPill` stops at once (`Running.scala:289`), also when the last command that
/// waited or left the stash failed.
#[test]
fn should_stop_at_once_at_a_poison_pill_when_the_last_waiting_command_failed() {
  for (before, pill_first) in [(Kind::Read, false), (Kind::Read, true), (Kind::StashFail, false)] {
    let fixture = Fixture::new("ResumeAfterTheLast");
    let (aggregate, _) = fixture.spawn_child(plain, resuming);
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, before, 1);
    fixture.send(&aggregate, Kind::Persist, 2);
    fixture.send(&aggregate, if before == Kind::Read { Kind::FailResume } else { Kind::UnstashAll }, 3);
    if pill_first {
      poison(&fixture, &aggregate);
    }
    fixture.answer(Answer::Accept);
    assert!(!fixture.has_stopped(&aggregate), "{before:?}, {pill_first}");
    poison(&fixture, &aggregate);
    assert!(fixture.has_stopped(&aggregate), "{before:?}, {pill_first}");
  }
}

/// A resume keeps an aggregate alive that has failed and can handle nothing. A `PoisonPill` ends it.
#[test]
fn should_stop_a_failed_aggregate_that_a_supervisor_around_the_effector_resumed() {
  for (kind, answer) in [(Kind::PersistThenFail, Answer::Accept), (Kind::Persist, Answer::Fail)] {
    for pill_first in [false, true] {
      let fixture = Fixture::new("StopAfterFailure");
      let (aggregate, _) = fixture.spawn_child(plain, resuming);
      fixture.answer(Answer::Accept);
      fixture.send(&aggregate, kind, 1);
      if pill_first {
        poison(&fixture, &aggregate);
      }
      fixture.answer(answer);
      assert!(!fixture.has_stopped(&aggregate), "{kind:?}");
      poison(&fixture, &aggregate);
      assert!(fixture.has_stopped(&aggregate), "{kind:?}, {pill_first}");
    }
  }
}

/// Without a first behavior the aggregate can handle nothing, so a resume does not bring it back.
#[test]
fn should_stop_an_aggregate_whose_first_behavior_failed_and_that_a_supervisor_around_the_effector_resumed() {
  for failure in ["an error", "a panic", "a setup"] {
    let (kit, journal) = (single_threaded_kit("FirstBehaviorFails"), HeldJournal::default());
    let recovering = EventSourcedEffector::behavior(config(&journal), move |_, _, _| match failure {
      | "an error" => Err(ActorError::message("a failing recovery handler")),
      | "a panic" => panic!("a panicking recovery handler"),
      | _ => Ok(Behaviors::setup(|_: &mut dyn ActorContext<Command>| panic!("a panicking setup"))),
    });
    let lost = lost_commands(&kit);
    let aggregate = kit.spawn(resuming(recovering));
    aggregate.tell(Command::new(Kind::Read, 1));
    run_until_idle(&kit);
    journal.answer(Answer::Accept);
    run_until_idle(&kit);
    aggregate.tell(Command::new(Kind::Read, 2));
    run_until_idle(&kit);
    assert_eq!(*lost.lock().expect("lost"), ["dead letter"], "{failure}");
    let classic = aggregate.to_classic().expect("a classic reference");
    assert!(!kit.system().classic().is_actor_terminated(&classic), "{failure}");
    let handles = journal.handles();
    aggregate.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
    run_until_idle(&kit);
    assert!(kit.system().classic().is_actor_terminated(&classic), "{failure}");
    assert!(journal.handles() < handles, "{failure}: the store stops with the aggregate");
  }
}

#[test]
fn should_release_the_waiting_commands_after_a_failure_that_a_supervisor_around_the_effector_resumed() {
  let (kit, journal, waiting) = (single_threaded_kit("ReleaseWaiting"), HeldJournal::default(), Arc::new(()));
  let recovering = EventSourcedEffector::behavior(config(&journal), |_, _, effector| {
    Ok(Behaviors::try_receive_with_signal(
      move |ctx: &mut dyn ActorContext<Option<Arc<()>>>, command| match command {
        | None => effector.persist_event(ctx, Event(1, PhantomData), |_, _| Ok(Behaviors::same())),
        | Some(_) => Ok(Behaviors::same()),
      },
      |_, _: &Signal| Ok(Behaviors::unhandled()),
    ))
  });
  let aggregate = kit.spawn(Behaviors::supervise(recovering).on_failure_any(SupervisorStrategy::resume()));
  run_until_idle(&kit);
  journal.answer(Answer::Accept);
  run_until_idle(&kit);
  aggregate.tell(None);
  aggregate.tell(Some(waiting.clone()));
  run_until_idle(&kit);
  assert_eq!(Arc::strong_count(&waiting), 2);
  journal.answer(Answer::Fail);
  run_until_idle(&kit);
  let classic = aggregate.to_classic().expect("a classic reference");
  assert!(!kit.system().classic().is_actor_terminated(&classic));
  assert_eq!(Arc::strong_count(&waiting), 1);
}
