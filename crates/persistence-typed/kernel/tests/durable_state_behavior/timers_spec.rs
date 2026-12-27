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

//! Port of Pekko v2.0.0 `DurableStateBehaviorTimersSpec`
//! (`persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/`).
//!
//! The test answers the store and moves the clock, so a timer message always arrives while the
//! aggregate waits for the store.

use std::{sync::Arc, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  timer::TimerScheduler,
};
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};

use crate::{effector::run_until_idle, state_sourced_effector::Fixture};

/// `testBehavior` of the original, or `testTimerFromSetupBehavior` when `from_setup` is set.
fn behavior(fixture: &Fixture, id: &'static str, from_setup: bool) -> Behavior<String> {
  let (log, store) = (fixture.log.clone(), fixture.store.clone());
  let schedule = |timers: &TimerScheduler<String>| {
    timers.start_single_timer("key", "scheduled".to_owned(), Duration::ZERO).expect("the scheduler takes the timer");
  };
  Behaviors::setup(move |_| {
    let (log, store) = (log.clone(), store.clone());
    Behaviors::with_timers(move |timers| {
      if from_setup {
        schedule(&timers);
      }
      let (log, store) = (log.clone(), Arc::new(store.clone()));
      let handler = move |_: &String, command: &String| -> Effect<String> {
        if command == "scheduled" {
          log.note("scheduled");
          return Effect::none().into();
        }
        if !from_setup {
          schedule(&timers);
        }
        if command == "cmd-0" {
          return Effect::none().into();
        }
        let (log, note) = (log.clone(), command.clone());
        Effect::persist(command.clone()).then_run(move |_| log.note(note)).into()
      };
      DurableStateBehavior::new(id, String::new(), store, handler).into_behavior()
    })
  })
}

/// Starts an aggregate, whose question for its state stays open.
fn spawn(fixture: &Fixture, behavior: Behavior<String>) -> ActorRef<String> {
  let actor = fixture.kit.spawn(behavior);
  run_until_idle(&fixture.kit);
  fixture.time_passes(Duration::from_millis(100));
  assert!(fixture.log.take().is_empty());
  actor
}

#[test]
fn be_able_to_schedule_message() {
  let fixture = Fixture::new();
  let actor = spawn(&fixture, behavior(&fixture, "c1", false));
  fixture.answer();
  actor.tell("cmd-0".to_owned());
  run_until_idle(&fixture.kit);
  fixture.time_passes(Duration::from_millis(100));
  assert_eq!(fixture.log.take(), ["scheduled"]);
}

#[test]
fn not_discard_timer_msg_due_to_stashing() {
  let fixture = Fixture::new();
  let actor = spawn(&fixture, behavior(&fixture, "c2", false));
  fixture.answer();
  actor.tell("cmd-1".to_owned());
  run_until_idle(&fixture.kit);
  fixture.time_passes(Duration::from_millis(100));
  assert!(fixture.log.take().is_empty(), "the timer message waits for the write");
  fixture.answer();
  assert_eq!(fixture.log.take(), ["cmd-1", "scheduled"]);
}

#[test]
fn be_able_to_schedule_message_from_setup() {
  let fixture = Fixture::new();
  let actor = spawn(&fixture, behavior(&fixture, "c3", true));
  fixture.answer();
  assert_eq!(fixture.log.take(), ["scheduled"]);
  let commands: Vec<_> = (1..=20).map(|n| format!("cmd-{n}")).collect();
  commands.iter().for_each(|command| actor.tell(command.clone()));
  run_until_idle(&fixture.kit);
  commands.iter().for_each(|_| fixture.answer());
  assert_eq!(fixture.log.take(), commands);

  // The new instance stashes the timer message while it recovers.
  drop(spawn(&fixture, behavior(&fixture, "c3", true)));
  fixture.answer();
  assert_eq!(fixture.log.take(), ["scheduled"]);
}
