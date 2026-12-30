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

//! Port of Pekko v2.0.0 `DurableStateBehaviorReplySpec`
//! (`persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/`).
//!
//! The effects that must not compile are `compile_fail` examples of `Effect::stash` and `ReplyEffect`.
//! The two tests about them here run what is left: an aggregate that goes on.

use std::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors},
};
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect, ReplyEffect, ReplyEffectWithStop};

use crate::{
  effector::run_until_idle,
  state_sourced_effector::{Fixture, InStore},
};

/// The probe of a test. It notes the replies in the log of `fixture`.
fn probe(fixture: &Fixture) -> ActorRef<i32> {
  let log = fixture.log.clone();
  fixture.kit.spawn(Behaviors::receive_message(move |reply: i32| {
    log.note(reply.to_string());
    Behaviors::same()
  }))
}

/// Runs `stoppingBehavior` of the original with one command. `writes` tells that the reply has to wait
/// for the store.
fn assert_replies_and_stops(
  effect: impl Fn(ActorRef<i32>) -> ReplyEffectWithStop<i32> + Send + Sync + 'static,
  replies: &[&str],
  writes: bool,
) {
  let fixture = Fixture::new();
  let handler = move |_: &i32, to: &ActorRef<i32>| effect(to.clone()).then_stop();
  let actor = fixture.kit.spawn(
    DurableStateBehavior::with_enforced_replies("c1", 0, handler)
      .in_store("test.state", &fixture.store)
      .into_behavior(),
  );
  actor.tell(probe(&fixture));
  run_until_idle(&fixture.kit);
  fixture.answer();
  if writes {
    assert!(fixture.log.take().is_empty());
    fixture.answer();
  }
  assert_eq!(fixture.log.take(), replies);
  assert!(fixture.kit.system().classic().is_actor_terminated(&actor.to_classic().expect("classic")));
}

#[test]
fn persist_then_reply_with_the_new_state_and_stop() {
  assert_replies_and_stops(|to| Effect::persist(1).then_reply(to, |state| *state), &["1"], true);
}

#[test]
fn reply_and_stop_without_persisting() {
  assert_replies_and_stops(|to| Effect::reply(to, 42), &["42"], false);
}

#[test]
fn retain_the_stop_capability_after_unstashing() {
  assert_replies_and_stops(|to| Effect::reply(to, 42).then_unstash_all(), &["42"], false);
}

#[test]
fn retain_the_stop_capability_through_a_generic_unstash_helper() {
  fn unstash<S>(effect: ReplyEffectWithStop<S>) -> ReplyEffectWithStop<S> {
    effect.then_unstash_all()
  }
  assert_replies_and_stops(|to| unstash(Effect::reply(to, 42)), &["42"], false);
}

/// Sends two commands to an aggregate that stores nothing.
fn assert_goes_on(effect: impl Fn(ActorRef<i32>) -> ReplyEffect<i32> + Send + Sync + 'static, replies: &[&str]) {
  let fixture = Fixture::new();
  let handler = move |_: &i32, to: &ActorRef<i32>| effect(to.clone());
  let actor = fixture.kit.spawn(
    DurableStateBehavior::with_enforced_replies("c1", 0, handler)
      .in_store("test.state", &fixture.store)
      .into_behavior(),
  );
  let probe = probe(&fixture);
  actor.tell(probe.clone());
  actor.tell(probe);
  run_until_idle(&fixture.kit);
  fixture.answer();
  assert_eq!(fixture.log.take(), replies);
  assert!(!fixture.kit.system().classic().is_actor_terminated(&actor.to_classic().expect("classic")));
}

#[test]
fn reject_stopping_a_stashed_command() {
  let is_first = AtomicBool::new(true);
  let effect = move |to| {
    if is_first.swap(false, Ordering::Relaxed) {
      Effect::stash().then_unstash_all()
    } else {
      Effect::reply(to, 42).into()
    }
  };
  assert_goes_on(effect, &["42", "42"]);
}

#[test]
fn require_helpers_to_retain_the_stop_capability_explicitly() {
  fn narrow(effect: impl Into<ReplyEffect<i32>>) -> ReplyEffect<i32> {
    effect.into().then_unstash_all()
  }
  assert_goes_on(|to| narrow(Effect::reply(to, 42)), &["42", "42"]);
}

#[test]
fn stop_after_explicitly_choosing_not_to_reply() {
  assert_replies_and_stops(|_| Effect::no_reply(), &[], false);
}

const DONE: i32 = -1;

#[derive(Clone)]
enum Command {
  IncrementWithConfirmation(ActorRef<i32>),
  IncrementReplyLater(ActorRef<i32>),
  ReplyNow(ActorRef<i32>),
  GetValue(ActorRef<i32>),
  DeleteWithConfirmation(ActorRef<i32>),
}

fn counter(fixture: &Fixture) -> Behavior<Command> {
  let store = fixture.store.clone();
  Behaviors::setup(move |ctx| {
    let me = ctx.self_ref();
    let handler = move |state: &i32, command: &Command| -> ReplyEffect<i32> {
      match command.clone() {
        | Command::IncrementWithConfirmation(to) => Effect::persist(state + 1).then_reply(to, |_| DONE).into(),
        | Command::IncrementReplyLater(to) => {
          let me = me.clone();
          Effect::persist(state + 1).then_run(move |_| me.tell(Command::ReplyNow(to))).then_no_reply().into()
        },
        | Command::ReplyNow(to) => Effect::reply(to, DONE).into(),
        | Command::GetValue(to) => Effect::reply(to, *state).into(),
        | Command::DeleteWithConfirmation(to) => Effect::delete().then_reply(to, |_| DONE).into(),
      }
    };
    DurableStateBehavior::with_enforced_replies("c1", 0, handler).in_store("test.state", &store).into_behavior()
  })
}

/// Sends `commands` to one counter, and returns the replies after the recovery and after each write.
fn replies_of(commands: &[fn(ActorRef<i32>) -> Command]) -> Vec<Vec<String>> {
  let fixture = Fixture::new();
  let actor = fixture.kit.spawn(counter(&fixture));
  let probe = probe(&fixture);
  for command in commands {
    actor.tell(command(probe.clone()));
  }
  run_until_idle(&fixture.kit);
  let mut replies = Vec::new();
  while fixture.store.open_request().is_some() {
    fixture.answer();
    replies.push(fixture.log.take());
  }
  replies
}

#[test]
fn persist_state_then_reply() {
  let increment = Command::IncrementWithConfirmation;
  assert_eq!(replies_of(&[increment, increment, increment]), [vec![], vec!["-1"], vec!["-1"], vec!["-1"]]);
}

#[test]
fn persist_state_then_reply_later() {
  assert_eq!(replies_of(&[Command::IncrementReplyLater]), [vec![], vec!["-1"]]);
}

#[test]
fn reply_to_query_command() {
  assert_eq!(replies_of(&[Command::IncrementWithConfirmation, Command::GetValue]), [vec![], vec!["-1", "1"]]);
}

#[test]
fn delete_state_then_reply() {
  let commands = [Command::IncrementWithConfirmation, Command::DeleteWithConfirmation, Command::GetValue];
  assert_eq!(replies_of(&commands), [vec![], vec!["-1"], vec!["-1", "0"]]);
}

#[test]
fn handle_commands_sequentially() {
  let (increment, get) = (Command::IncrementWithConfirmation, Command::GetValue);
  let commands = [increment, increment, increment, get, increment, increment, Command::DeleteWithConfirmation, get];
  let expected = [vec![], vec!["-1"], vec!["-1"], vec!["-1", "3"], vec!["-1"], vec!["-1"], vec!["-1", "0"]];
  assert_eq!(replies_of(&commands), expected);
}
