// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The questions of the test kit in every phase of an aggregate (`Recovering.scala:101-103`,
//! `Running.scala:116-118,184-198,299-301`, `RequestingRecoveryPermit.scala:59-66`).
//!
//! The test answers the store, so it decides when a phase ends.

use std::sync::Arc;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{poison_pill::PoisonPill, Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_persistence_typed_kernel::{
  durable_state::{DurableStateBehavior, Effect},
  state::{StateQuery, StateSourcedEffector},
};

use crate::{
  effector::run_until_idle,
  state_sourced_effector::{Fixture, Total},
};

/// The same counter as a behavior with effects and as an aggregate that calls the effector.
fn counters(fixture: &Fixture) -> [Behavior<u64>; 2] {
  let by_effects = DurableStateBehavior::from_config(fixture.config("effects"), |total: &Total, by: &u64, _| {
    Effect::persist(Total::new(total.0 + by))
  });
  let by_effector = StateSourcedEffector::behavior(fixture.config("effector"), |_, _, effector| {
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<u64>, by| {
      let next = effector.with_state(ctx, |total| Total::new(total.0 + by))?;
      effector.persist_state(ctx, next, |_, _| Ok(Behaviors::same()))
    }))
  });
  [by_effects.into_behavior(), by_effector]
}

/// Asks for the ID. The answer goes to the log.
fn ask_id(fixture: &Fixture, actor: &ActorRef<u64>) {
  let ids = fixture.log.clone();
  let reply_to = fixture.kit.spawn(Behaviors::receive_message(move |id: String| {
    ids.note(format!("ID {id}"));
    Behaviors::same()
  }));
  assert!(StateQuery::<Total>::PersistenceId(reply_to).ask(actor));
  run_until_idle(&fixture.kit);
}

/// Asks for the state. The answer goes to the log.
fn ask_state(fixture: &Fixture, actor: &ActorRef<u64>) {
  let states = fixture.log.clone();
  let read = move |total: &Total| states.note(format!("state {}", total.0));
  assert!(StateQuery::State(Arc::new(read)).ask(actor));
  run_until_idle(&fixture.kit);
}

fn has_stopped(fixture: &Fixture, actor: &ActorRef<u64>) -> bool {
  fixture.kit.system().classic().is_actor_terminated(&actor.to_classic().expect("classic"))
}

fn poison(fixture: &Fixture, actor: &ActorRef<u64>) {
  actor.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
  run_until_idle(&fixture.kit);
}

fn sorted(fixture: &Fixture) -> Vec<String> {
  let mut entries = fixture.log.take();
  entries.sort();
  entries
}

#[test]
fn a_question_waits_for_the_recovery_and_for_the_write_before_it() {
  let fixture = Fixture::new();
  for (counter, id) in counters(&fixture).into_iter().zip(["ID effects", "ID effector"]) {
    let actor = fixture.kit.spawn(counter);
    run_until_idle(&fixture.kit);
    ask_id(&fixture, &actor);
    assert!(fixture.log.take().is_empty(), "the state is not loaded");
    fixture.answer();
    assert_eq!(sorted(&fixture), [id, "RecoveryCompleted sees 0"]);

    actor.tell(3);
    ask_state(&fixture, &actor);
    assert_eq!(fixture.log.take(), [""; 0], "the write is open");
    fixture.answer();
    assert_eq!(fixture.log.take(), ["state 3"]);

    ask_id(&fixture, &actor);
    ask_state(&fixture, &actor);
    assert_eq!(fixture.log.take(), [id, "state 3"]);
  }
}

/// An answered question takes nothing out of the stash and does not stop the aggregate
/// (`Running.scala:184-198`). The next command does both.
#[test]
fn a_question_after_a_poison_pill_is_answered_before_the_aggregate_stops() {
  let fixture = Fixture::new();
  for (counter, id) in counters(&fixture).into_iter().zip(["ID effects", "ID effector"]) {
    let actor = fixture.kit.spawn(counter);
    run_until_idle(&fixture.kit);
    fixture.answer();
    actor.tell(3);
    run_until_idle(&fixture.kit);
    fixture.log.take();
    poison(&fixture, &actor);
    ask_id(&fixture, &actor);
    ask_state(&fixture, &actor);
    assert_eq!(fixture.log.take(), [""; 0], "the write is open");
    fixture.answer();
    assert_eq!(fixture.log.take(), [id], "the second question waits for a command");
    assert!(!has_stopped(&fixture, &actor));

    actor.tell(4);
    run_until_idle(&fixture.kit);
    fixture.answer();
    assert_eq!(fixture.log.take(), ["state 7"]);
    actor.tell(1);
    run_until_idle(&fixture.kit);
    fixture.answer();
    assert_eq!(fixture.log.take(), ["PostStop sees 8"]);
    assert!(has_stopped(&fixture, &actor));
  }
}
