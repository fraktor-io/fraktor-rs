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

//! Supervisors inside and around the effector, state-update vs side-effect separation, and
//! inner restarts preserving stored state (`Running.scala:797-833,1009-1041`, `#2533`).

use std::{marker::PhantomData, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{poison_pill::PoisonPill, Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_persistence_typed_kernel::EventSourcedEffector;
use fraktor_testkit_typed::ManualTime;

use crate::aggregate_fixture::{
  config, lost_commands, persistence_setup, plain, restarting, resuming, run_until_idle, stopping, supervised,
  test_kit_with_journal, test_kit_with_setup, Answer, Command, Event, Fixture, HeldJournal, Kind, Reaction, Wrap,
};

const BACKOFF: Duration = Duration::from_secs(1);

fn backing_off(aggregate: Behavior<Command>) -> Behavior<Command> {
  Behaviors::supervise(aggregate).on_failure_any(SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0))
}

fn poison(fixture: &Fixture, aggregate: &ActorRef<Command>) {
  aggregate.clone().unsafe_upcast::<PoisonPill>().tell(PoisonPill);
  run_until_idle(&fixture.kit);
}

/// Inner restart supervisors keep all stored events because state lives in the effector host
/// and `/system` plugin actors are never stopped when user children stop (#2533).
#[test]
fn should_keep_stored_events_when_a_supervisor_inside_the_effector_restarts() {
  for (case, inside, command) in [
    ("restart", restarting as Wrap, Some(Kind::FailRestart)),
    ("restart on panic", restarting, Some(Kind::Panic)),
    ("restart after a signal", restarting, None),
    ("restart keeping children", supervised, Some(Kind::FailRestart)),
  ] {
    let fixture = Fixture::watching("RestartInsidePreservesState", &[Reaction::Crash]);
    let (aggregate, ends) = fixture.spawn_child(inside, plain);
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Persist, 1);
    fixture.answer(Answer::Accept);
    fixture.take_log();
    match command {
      | Some(kind) => fixture.send(&aggregate, kind, 2),
      | None => fixture.stop_watched(0),
    }
    assert!(!fixture.has_stopped(&aggregate), "{case}");
    assert!(ends.lock().expect("ends").is_empty(), "{case}");
    fixture.take_log();
    fixture.send(&aggregate, Kind::Read, 3);
    assert_eq!(fixture.take_log(), ["handled 3"], "{case}: the command runs");
    assert_eq!(fixture.held(), [1], "{case}: stored events survive inner restart");
  }
}

#[test]
fn should_preserve_stored_events_across_backoff_restart_inside_effector() {
  let journal = HeldJournal::default();
  let setup = ManualTime::config().with_setup(persistence_setup(&journal));
  let kit = test_kit_with_setup("InnerBackoff", setup);
  let time = ManualTime::from_system(kit.system());
  let fixture = Fixture::over(kit, journal, &[]);
  let (aggregate, ends) = fixture.spawn_child(backing_off, plain);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Persist, 1);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Crash, 2);
  time.time_passes(BACKOFF * 2);
  run_until_idle(&fixture.kit);
  fixture.take_log();
  fixture.send(&aggregate, Kind::Read, 3);
  assert_eq!(fixture.take_log(), ["handled 3"], "the command runs after the backoff");
  assert!(!fixture.has_stopped(&aggregate));
  assert!(ends.lock().expect("ends").is_empty());
  assert_eq!(fixture.held(), [1]);
}

#[test]
fn should_let_a_supervisor_around_the_effector_restart_after_any_failure() {
  for failure in [Kind::Crash, Kind::Panic, Kind::PersistThenFail] {
    let fixture = Fixture::new("RestartAround");
    let (aggregate, _) = fixture.spawn_child(plain, restarting);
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
      fixture.answer(Answer::Accept);
    }
    fixture.send(&aggregate, Kind::Read, 4);
    assert_eq!(fixture.held(), stored, "{failure:?}");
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
    fixture.send(&aggregate, Kind::Crash, 5);
    fixture.send(&aggregate, Kind::Read, 6);
    assert_eq!(fixture.held(), [1, 4]);
    assert!(ends.lock().expect("ends").is_empty());
  }
}

/// Pekko applies events to state before running post-persist side effects
/// (`Running.scala:797-833, 1009-1041`). Resuming after a callback fails keeps the updated state.
#[test]
fn should_resume_with_updated_state_after_a_callback_failed() {
  for (inside, around) in [(resuming as Wrap, plain as Wrap), (plain, resuming)] {
    let fixture = Fixture::new("CallbackFailsResume");
    let (aggregate, ends) = fixture.spawn_child(inside, around);
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::PersistThenFail, 1);
    fixture.send(&aggregate, Kind::Read, 2);
    fixture.answer(Answer::Accept);
    assert!(!fixture.has_stopped(&aggregate));
    assert!(ends.lock().expect("ends").is_empty());
    fixture.send(&aggregate, Kind::Read, 3);
    assert_eq!(fixture.held(), [1], "updated state is visible after callback failure resume");
  }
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

/// After a write, Pekko handles a command also when a `PoisonPill` waits, then one waiting command
/// after the other, and stops after the last (`Running.scala:268-277, 1020-1023`).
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

#[test]
fn should_stop_a_failed_aggregate_that_a_supervisor_around_the_effector_resumed() {
  for pill_first in [false, true] {
    let fixture = Fixture::new("StopAfterFailure");
    let (aggregate, _) = fixture.spawn_child(plain, resuming);
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Persist, 1);
    if pill_first {
      poison(&fixture, &aggregate);
    }
    fixture.answer(Answer::Fail);
    assert!(!fixture.has_stopped(&aggregate));
    poison(&fixture, &aggregate);
    assert!(fixture.has_stopped(&aggregate), "{pill_first}");
  }
}

#[test]
fn should_stop_an_aggregate_whose_first_behavior_failed_and_that_a_supervisor_around_the_effector_resumed() {
  for failure in ["an error", "a panic", "a setup"] {
    let journal = HeldJournal::default();
    let kit = test_kit_with_journal("FirstBehaviorFails", &journal);
    let recovering = EventSourcedEffector::behavior(config(), move |_, _, _| match failure {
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
    aggregate.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
    run_until_idle(&kit);
    assert!(kit.system().classic().is_actor_terminated(&classic), "{failure}");
  }
}

#[test]
fn should_release_the_waiting_commands_after_a_failure_that_a_supervisor_around_the_effector_resumed() {
  let (journal, waiting) = (HeldJournal::default(), Arc::new(()));
  let kit = test_kit_with_journal("ReleaseWaiting", &journal);
  let recovering = EventSourcedEffector::behavior(config(), |_, _, effector| {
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

/// Also verify that restarting inside `transform_messages` keeps all stored events (#2533).
#[test]
fn should_keep_stored_events_when_restarting_inside_transform_messages() {
  struct Inner(Kind);
  let fixture = Fixture::new("RestartInsideTransform");
  let log = fixture.log.clone();
  let recovering: Behavior<Command> = EventSourcedEffector::behavior(config(), move |_, _, effector| {
    let log = log.clone();
    let inner_eff = effector.clone();
    let failing = Behaviors::try_receive(move |_: &mut dyn ActorContext<Inner>, Inner(kind)| match kind {
      | Kind::FailRestart => Err(ActorError::message("restart inner")),
      | _ => {
        *log.held.lock().expect("held") = inner_eff.with_state(|s| s.0.clone())?;
        Ok(Behaviors::same())
      },
    });
    let restarting: Behavior<Inner> = Behaviors::supervise(failing).on_failure_any(SupervisorStrategy::restart());
    let transformed = restarting.transform_messages(|cmd: Command| Some(Inner(cmd.kind)));
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Command>, cmd: Command| match cmd.kind {
      | Kind::Persist => {
        let next_transformed = transformed.clone();
        effector.persist_event(ctx, Event(cmd.id, PhantomData), move |_, _| Ok(next_transformed))
      },
      | _ => ctx.try_delegate(transformed.clone(), cmd),
    }))
  });
  let aggregate = fixture.kit.spawn(recovering);
  run_until_idle(&fixture.kit);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Persist, 1);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::FailRestart, 2);
  fixture.send(&aggregate, Kind::Read, 3);
  assert!(!fixture.has_stopped(&aggregate));
  assert_eq!(fixture.held(), [1]);
}
