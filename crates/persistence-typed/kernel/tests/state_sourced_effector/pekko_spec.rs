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

//! Ports of Pekko v2.0.0 `DurableStateRevisionSpec` and `DurableStateBehaviorStashOverflowSpec`
//! (`persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/`).
//!
//! `Effect.stash` and `Effect.thenUnstashAll` are a `StashBuffer` of the test here, because the
//! effector leaves the user stash to the behavior.

use std::sync::{Arc, Mutex};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::Behaviors,
  context::ActorContext,
  eventstream::{Dropped, EventStream},
  stash::StashBuffer,
};
use fraktor_persistence_testkit::memory::InMemoryDurableStateStore;
use fraktor_persistence_typed_kernel::state::{
  DurableStateSignal, StateEffectorSignal, StateSourcedEffector, StateSourcedEffectorConfig,
};

use super::{
  account::{Fixture, Log},
  held_store::{AsText, InStore, Total},
};
use crate::effector::run_until_idle;

const NORMAL: u64 = 1;
const STASHING: u64 = 2;

/// `DurableStateRevisionSpec.durableState`.
fn spawn(fixture: &Fixture, store: &InMemoryDurableStateStore, id: &str) -> ActorRef<&'static str> {
  let (log, signals) = (fixture.log.clone(), fixture.log.clone());
  let revisions = Arc::new(Mutex::new(None::<StateSourcedEffector<Total, &'static str>>));
  let seen = revisions.clone();
  let config = StateSourcedEffectorConfig::new(id, || Total::new(0), AsText)
    .in_store("test.state", store)
    .with_signal_handler(move |_, signal| {
      let is_completed = matches!(signal, StateEffectorSignal::DurableState(DurableStateSignal::RecoveryCompleted));
      if is_completed {
        signals.note("recovery completed");
      }
      Ok(is_completed)
    });
  let actor = fixture.kit.spawn(StateSourcedEffector::behavior(config, move |_, _, effector| {
    log.note(format!("{} on recovered", effector.last_revision()));
    *seen.lock().unwrap() = Some(effector.clone());
    let (log, stash) = (log.clone(), StashBuffer::new(10));
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<&'static str>, command| {
      let state = effector.with_state(ctx, |state| state.0)?;
      let revision = effector.last_revision();
      match command {
        | "unstash" if state == STASHING => {
          log.note(format!("{revision} unstash"));
          let stash = stash.clone();
          effector.persist_state(ctx, Total::new(NORMAL), move |ctx, _| stash.try_unstash_all(ctx, Behaviors::same()))
        },
        | command if state == STASHING => {
          stash.try_stash(command)?;
          Ok(Behaviors::same())
        },
        | "cmd" => {
          log.note(format!("{revision} on command"));
          let (log, handle) = (log.clone(), effector.clone());
          effector.persist_state(ctx, Total::new(NORMAL), move |_, _| {
            log.note(format!("{} then run", handle.last_revision()));
            Ok(Behaviors::same())
          })
        },
        | "stash" => {
          log.note(format!("{revision} stash"));
          effector.persist_state(ctx, Total::new(STASHING), |_, _| Ok(Behaviors::same()))
        },
        | _ => effector.persist_state(ctx, Total::new(NORMAL), |_, _| Ok(Behaviors::same())),
      }
    }))
  }));
  run_until_idle(&fixture.kit);
  assert!(revisions.lock().unwrap().is_some());
  actor
}

fn send(fixture: &Fixture, actor: &ActorRef<&'static str>, commands: &[&'static str]) {
  for command in commands {
    actor.tell(command);
  }
  run_until_idle(&fixture.kit);
}

fn take(log: &Log) -> String {
  log.take().join(", ")
}

#[test]
fn revision_is_accessible_in_the_handlers() {
  let (fixture, store) = (Fixture::new(), InMemoryDurableStateStore::new());
  let actor = spawn(&fixture, &store, "pid-1");
  assert_eq!(take(&fixture.log), "recovery completed, 0 on recovered");
  send(&fixture, &actor, &["cmd", "cmd"]);
  assert_eq!(take(&fixture.log), "0 on command, 1 then run, 1 on command, 2 then run");
  fixture.kit.stop(&actor);

  let again = spawn(&fixture, &store, "pid-1");
  assert_eq!(take(&fixture.log), "recovery completed, 2 on recovered");
  send(&fixture, &again, &["cmd"]);
  assert_eq!(take(&fixture.log), "2 on command, 3 then run");
}

#[test]
fn revision_is_available_while_unstashing() {
  let fixture = Fixture::new();
  let actor = spawn(&fixture, &Arc::default(), "pid-2");
  fixture.log.take();
  send(&fixture, &actor, &["stash", "cmd", "cmd", "cmd", "unstash"]);
  assert_eq!(
    take(&fixture.log),
    "0 stash, 1 unstash, 2 on command, 3 then run, 3 on command, 4 then run, 4 on command, 5 then run"
  );
}

#[test]
fn revision_counts_a_write_without_a_callback() {
  let fixture = Fixture::new();
  let actor = spawn(&fixture, &Arc::default(), "pid-3");
  fixture.log.take();
  send(&fixture, &actor, &["cmd", "snapshot", "cmd"]);
  assert_eq!(take(&fixture.log), "0 on command, 1 then run, 2 on command, 3 then run");
}

#[test]
fn a_large_read_only_batch_is_unstashed_in_order() {
  const SIZE: usize = 5000;
  let fixture = Fixture::new();
  let replies = Arc::new(Mutex::new(Vec::new()));
  let config = StateSourcedEffectorConfig::new("read-only-user-stash", || Total::new(0), AsText)
    .in_store("test.state", &InMemoryDurableStateStore::new());
  let seen = replies.clone();
  let actor = fixture.kit.spawn(StateSourcedEffector::behavior(config, move |_, _, effector| {
    let (replies, stash) = (seen.clone(), StashBuffer::new(SIZE));
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<usize>, index| {
      let is_enabled = effector.with_state(ctx, |state| state.0 == NORMAL)?;
      if index == 0 {
        let stash = stash.clone();
        return effector
          .persist_state(ctx, Total::new(NORMAL), move |ctx, _| stash.try_unstash_all(ctx, Behaviors::same()));
      }
      if is_enabled {
        replies.lock().unwrap().push(index);
      } else {
        stash.try_stash(index)?;
      }
      Ok(Behaviors::same())
    }))
  }));
  run_until_idle(&fixture.kit);
  (1..=SIZE).for_each(|index| actor.tell(index));
  run_until_idle(&fixture.kit);
  assert!(replies.lock().unwrap().is_empty());
  actor.tell(0);
  actor.tell(SIZE + 1);
  run_until_idle(&fixture.kit);
  assert!(replies.lock().unwrap().iter().copied().eq(1..=SIZE + 1));
}

/// `DurableStateBehaviorStashOverflowSpec`: a long queue of waiting commands uses no stack.
#[test]
fn stashing_in_a_busy_aggregate_does_not_overflow_the_stack() {
  const CAPACITY: u64 = 20_000;
  let fixture = Fixture::new();
  let dropped = Arc::new(Mutex::new(0));
  let drops = dropped.clone();
  let listener = fixture.kit.spawn(Behaviors::receive_message(move |_: Dropped| {
    *drops.lock().unwrap() += 1;
    Behaviors::same()
  }));
  fixture.kit.system().event_stream().tell(EventStream::subscribe(listener));
  let handled = Arc::new(Mutex::new(0));
  let seen = handled.clone();
  let config = StateSourcedEffectorConfig::new("id-1", || Total::new(0), AsText)
    .in_store("test.state", &fixture.store)
    .with_stash_capacity(CAPACITY.try_into().expect("not zero"));
  let actor = fixture.kit.spawn(StateSourcedEffector::behavior(config, move |_, _, effector| {
    let handled = seen.clone();
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<bool>, persists| {
      if persists {
        return effector.persist_state(ctx, Total::new(NORMAL), |_, _| Ok(Behaviors::same()));
      }
      *handled.lock().unwrap() += 1;
      Ok(Behaviors::same())
    }))
  }));
  run_until_idle(&fixture.kit);
  fixture.answer();
  actor.tell(true);
  (0..=CAPACITY * 2).for_each(|_| actor.tell(false));
  run_until_idle(&fixture.kit);
  assert_eq!((*handled.lock().unwrap(), *dropped.lock().unwrap()), (0, CAPACITY + 1));
  fixture.answer();
  assert_eq!(*handled.lock().unwrap(), CAPACITY);
}
