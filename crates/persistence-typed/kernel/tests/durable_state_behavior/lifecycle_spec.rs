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

//! The user stash, the stop and the settings of a durable state aggregate.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{poison_pill::PoisonPill, Behaviors, SupervisorStrategy},
  eventstream::{DeadLetter, EventStream},
};
use fraktor_persistence_typed_domain::effector::TypedStashOverflowStrategy;
use fraktor_persistence_typed_kernel::{
  durable_state::{DurableStateBehavior, Effect},
  SnapshotAdapter,
};

use crate::{
  effector::{lost_messages, run_until_idle},
  state_sourced_effector::{Fixture, InStore, Log, BACKOFF},
};

#[derive(Clone, Copy)]
enum Command {
  /// Waits in the stash until the aggregate has a state. Then notes its number.
  Read(u8),
  /// The same, but persists before it notes its number.
  Write(u8),
  /// Persists, and then unstashes.
  Release,
}

/// An aggregate whose failed writes restart it.
fn gate(fixture: &Fixture) -> DurableStateBehavior<Command, i32> {
  let log = fixture.log.clone();
  let handler = move |state: &i32, command: &Command| -> Effect<i32> {
    let note = |number: u8| {
      let log = log.clone();
      move |state: &i32| log.note(format!("{number} at {state}"))
    };
    match *command {
      | Command::Release => Effect::persist(state + 1).then_unstash_all(),
      | _ if *state == 0 => Effect::stash().into(),
      | Command::Read(number) => Effect::none().then_run(note(number)).into(),
      | Command::Write(number) => Effect::persist(state + 1).then_run(note(number)).into(),
    }
  };
  DurableStateBehavior::new("gate", 0, handler)
    .in_store("test.state", &fixture.store)
    .on_persist_failure(SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0))
}

fn spawn<M: Clone + Send + 'static>(fixture: &Fixture, behavior: DurableStateBehavior<M, i32>) -> ActorRef<M> {
  let actor = fixture.kit.spawn(behavior.into_behavior());
  run_until_idle(&fixture.kit);
  fixture.answer();
  actor
}

fn send<M: Send + 'static>(fixture: &Fixture, actor: &ActorRef<M>, commands: impl IntoIterator<Item = M>) {
  commands.into_iter().for_each(|command| actor.tell(command));
  run_until_idle(&fixture.kit);
}

fn has_stopped<M: 'static>(fixture: &Fixture, actor: &ActorRef<M>) -> bool {
  fixture.kit.system().classic().is_actor_terminated(&actor.to_classic().expect("classic"))
}

/// An aggregate that fails the write of the first of three released commands.
fn failing_drain(fixture: &Fixture) -> ActorRef<Command> {
  let actor = spawn(fixture, gate(fixture));
  send(fixture, &actor, [Command::Write(1), Command::Read(2), Command::Write(3), Command::Release]);
  fixture.answer();
  send(fixture, &actor, [Command::Read(4)]);
  fixture.fail();
  assert!(fixture.log.take().is_empty());
  actor
}

#[test]
fn a_restart_goes_on_with_the_released_commands() {
  let fixture = Fixture::new();
  let actor = failing_drain(&fixture);
  fixture.time_passes(BACKOFF * 2);
  fixture.answer();
  assert_eq!(fixture.log.take(), ["2 at 1"]);
  fixture.answer();
  assert_eq!(fixture.log.take(), ["3 at 2", "4 at 2"]);
  assert!(!has_stopped(&fixture, &actor));
}

#[test]
fn a_poison_pill_during_the_recovery_waits_for_the_released_commands() {
  let fixture = Fixture::new();
  let actor = failing_drain(&fixture);
  fixture.time_passes(BACKOFF * 2);
  actor.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
  run_until_idle(&fixture.kit);
  fixture.answer();
  assert!(!has_stopped(&fixture, &actor));
  fixture.answer();
  assert_eq!(fixture.log.take(), ["2 at 1", "3 at 2", "4 at 2"]);
  assert!(has_stopped(&fixture, &actor));
}

#[test]
fn a_failure_of_the_store_stops_an_aggregate_without_a_strategy() {
  let fixture = Fixture::new();
  let plain = DurableStateBehavior::new("plain", 0, |state, _: &()| Effect::persist(state + 1));
  let actor = spawn(&fixture, plain.in_store("test.state", &fixture.store));
  send(&fixture, &actor, [()]);
  fixture.fail();
  assert!(has_stopped(&fixture, &actor));
}

#[test]
fn a_full_stash_drops_the_command_or_fails_the_aggregate() {
  for (strategy, fails) in [(TypedStashOverflowStrategy::Drop, false), (TypedStashOverflowStrategy::Fail, true)] {
    let fixture = Fixture::new();
    let lost = lost_messages::<Command>(&fixture.kit);
    let behavior = gate(&fixture).with_stash_capacity(1.try_into().expect("not zero"));
    let actor = spawn(&fixture, behavior.with_stash_overflow_strategy(strategy));
    send(&fixture, &actor, [Command::Read(1), Command::Read(2)]);
    assert_eq!(has_stopped(&fixture, &actor), fails);
    assert_eq!(lost.lock().expect("lost").contains(&"dropped"), !fails);
  }
}

/// `DurableStateSettings.scala:60-68` with `stash-capacity = 4096` and `stash-overflow-strategy = "drop"`
/// of `persistence-typed/src/main/resources/reference.conf:29,39`.
#[test]
fn the_default_stash_keeps_4096_commands_and_drops_the_next_one() {
  let fixture = Fixture::new();
  let lost = lost_messages::<Command>(&fixture.kit);
  let actor = spawn(&fixture, gate(&fixture));
  send(&fixture, &actor, [Command::Read(1); 4096]);
  assert!(lost.lock().expect("lost").is_empty());
  send(&fixture, &actor, [Command::Read(2)]);
  assert_eq!(*lost.lock().expect("lost"), ["dropped"]);
  assert!(!has_stopped(&fixture, &actor));
}

#[test]
fn an_unhandled_command_is_published_and_its_callbacks_run_in_order() {
  let fixture = Fixture::new();
  let lost = lost_messages::<u8>(&fixture.kit);
  let log = fixture.log.clone();
  let handler = move |_: &i32, _: &u8| {
    let (first, second) = (log.clone(), log.clone());
    Effect::unhandled().then_run(move |_| first.note("first")).then_run(move |_| second.note("second"))
  };
  let actor = spawn(&fixture, DurableStateBehavior::new("picky", 0, handler).in_store("test.state", &fixture.store));
  send(&fixture, &actor, [1]);
  assert_eq!(fixture.log.take(), ["first", "second"]);
  assert_eq!(*lost.lock().expect("lost"), ["unhandled"]);
}

/// Stashes a payload, and stops without one.
fn stop_with_stash(fixture: &Fixture, unstashes: bool) -> DurableStateBehavior<Option<Arc<()>>, i32> {
  let handler = move |_: &i32, payload: &Option<Arc<()>>| -> Effect<i32> {
    match payload {
      | Some(_) => Effect::stash().into(),
      | None if unstashes => Effect::stop().then_unstash_all(),
      | None => Effect::stop().into(),
    }
  };
  DurableStateBehavior::new("stopping", 0, handler).in_store("test.state", &fixture.store)
}

/// `StashManagement.scala:77-90`: the stopped behavior gets the oldest stashed command.
#[test]
fn a_stop_with_an_unstash_sends_the_oldest_command_to_the_dead_letters() {
  for (unstashes, expected) in [(true, vec!["dead letter"]), (false, vec![])] {
    let fixture = Fixture::new();
    let lost = lost_messages::<Option<Arc<()>>>(&fixture.kit);
    let actor = spawn(&fixture, stop_with_stash(&fixture, unstashes));
    let payload = Arc::new(());
    send(&fixture, &actor, [Some(payload.clone()), Some(payload.clone()), None]);
    assert!(has_stopped(&fixture, &actor));
    assert_eq!(*lost.lock().expect("lost"), expected);
    assert_eq!(Arc::strong_count(&payload), 1);
  }
}

#[derive(Clone, Copy)]
enum Leave {
  Stash(u8),
  /// Stops after a write, and unstashes when it is set.
  Quit(bool),
}

/// `StashManagement.scala:77-90,98-105`: one command goes to the dead letters. It comes from the user
/// stash when the effect released one there, and otherwise from those that waited for the write.
#[test]
fn a_stop_after_a_write_sends_one_command_to_the_dead_letters() {
  for (stashed, unstashes, expected) in [(true, true, 1), (true, false, 3), (false, true, 3)] {
    let fixture = Fixture::new();
    let log = fixture.log.clone();
    let on_dead_letter = fixture.kit.spawn(Behaviors::receive_message(move |letter: DeadLetter| {
      if let Some(Leave::Stash(number)) = letter.with_message(|command: &Leave| *command) {
        log.note(number.to_string());
      }
      Behaviors::same()
    }));
    fixture.kit.system().event_stream().tell(EventStream::subscribe(on_dead_letter));
    let handler = |state: &i32, command: &Leave| -> Effect<i32> {
      match *command {
        | Leave::Stash(_) => Effect::stash().into(),
        | Leave::Quit(true) => Effect::persist(state + 1).then_stop().then_unstash_all(),
        | Leave::Quit(false) => Effect::persist(state + 1).then_stop().into(),
      }
    };
    let actor =
      spawn(&fixture, DurableStateBehavior::new("leaving", 0, handler).in_store("test.state", &fixture.store));
    if stashed {
      send(&fixture, &actor, [Leave::Stash(1), Leave::Stash(2)]);
    }
    send(&fixture, &actor, [Leave::Quit(unstashes), Leave::Stash(3), Leave::Stash(4)]);
    fixture.answer();
    assert!(has_stopped(&fixture, &actor));
    assert_eq!(fixture.log.take(), [expected.to_string()], "stashed {stashed}, unstashes {unstashes}");
  }
}

#[test]
fn a_stop_releases_the_stash_of_its_own_actor_only() {
  let fixture = Fixture::new();
  let template = stop_with_stash(&fixture, false).into_behavior();
  let actors = [(); 2].map(|()| {
    let actor = fixture.kit.spawn(template.clone());
    run_until_idle(&fixture.kit);
    fixture.answer();
    actor
  });
  let payload = Arc::new(());
  for actor in &actors {
    send(&fixture, actor, [Some(payload.clone())]);
  }
  assert_eq!(Arc::strong_count(&payload), 3);
  for (actor, left) in actors.iter().zip([2, 1]) {
    send(&fixture, actor, [None]);
    assert_eq!(Arc::strong_count(&payload), left);
  }
}

/// Stores a number as text with a unit.
struct WithUnit(Log);

impl SnapshotAdapter<i32> for WithUnit {
  fn adapt_to_journal(&self, state: &i32) -> Message {
    Message::new(format!("{state} yen"))
  }

  fn adapt_from_journal(&self, payload: &Message) -> Result<i32, ActorError> {
    let text = payload.downcast_ref::<String>().expect("text");
    self.0.note(format!("loaded {text}"));
    text.trim_end_matches(" yen").parse().map_err(|_| ActorError::message("not a number"))
  }
}

#[test]
fn the_store_gets_the_tag_and_the_adapted_state() {
  let fixture = Fixture::new();
  let describe = || {
    DurableStateBehavior::new("price", 0, |state, amount: &i32| Effect::persist(state + amount))
      .in_store("test.state", &fixture.store)
      .with_tag("prices")
      .snapshot_adapter(WithUnit(fixture.log.clone()))
  };
  assert_eq!(describe().persistence_id(), "price");
  let actor = spawn(&fixture, describe());
  send(&fixture, &actor, [7]);
  fixture.answer();
  let (record, revision) = fixture.store.stored("price");
  let record = record.expect("a record");
  assert_eq!((record.payload.as_slice(), record.tag.as_str(), revision), (&b"7 yen"[..], "prices", 1));
  fixture.kit.stop(&actor);
  drop(spawn(&fixture, describe()));
  assert_eq!(fixture.log.take(), ["loaded 7 yen"]);
}

#[test]
fn only_an_effect_that_persists_has_a_state() {
  assert_eq!(Effect::persist(7).then_run(|_| {}).state(), Some(&7));
  assert_eq!(Effect::<i32>::delete().state(), None);
  assert_eq!(Effect::<i32>::stop().state(), None);
}
