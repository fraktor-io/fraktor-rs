// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Behavioral equivalents of the Java builder tests of Pekko v2.0.0
//! (`9fbd2283b1cf701c90a1223bf621942c191db61f`), `BehaviorBuilderTest.java` and
//! `ReceiveBuilderTest.java` in
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/javadsl`.
//!
//! The port has one DSL and no `BehaviorBuilder` or `ReceiveBuilder`: a
//! handler matches on its message itself. `Box<dyn Any + Send>` stands for
//! `Object`, a downcast for the `Class` of a case, and a guard for its
//! predicate. The ledger records the original cases as not built and names
//! these tests as their alternatives.

use std::any::Any;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

type Object = Box<dyn Any + Send>;

fn object(value: impl Any + Send) -> Object {
  Box::new(value)
}

// `caseSelectedInOrderAdded` and `applyPredicate`: both arms accept "other" and
// the first one handles it, the guard refuses "message", and `same` keeps the
// behavior (BehaviorBuilderTest.java:77-97,117-138, ReceiveBuilderTest.java:68-88,91-112).
#[test]
fn the_first_arm_whose_type_and_guard_match_handles_the_message() {
  let kit = ActorTestKit::new("JavaBuilderOrder");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::receive_message_partial(move |message: Object| {
    match message.downcast::<String>() {
      | Ok(text) if *text == "other" => reply.tell(format!("handler 1: {text}")),
      | Ok(text) => reply.tell(format!("handler 2: {text}")),
      | Err(message) => return PartialReceive::Unhandled(message),
    }
    PartialReceive::Handled(Behaviors::same())
  }));

  actor.tell(object("message".to_owned()));
  probe.expect_message("handler 2: message".to_owned());
  actor.tell(object("other".to_owned()));
  probe.expect_message("handler 1: other".to_owned());
  actor.tell(object("message".to_owned()));
  probe.expect_message("handler 2: message".to_owned());
}

// `handleMessageBasedOnEquality` (BehaviorBuilderTest.java:100-114). A message of
// another value or type matches no case, so it is unhandled as in
// `BuiltBehavior.receive` (BehaviorBuilder.scala:203-216).
#[test]
fn an_arm_matches_an_equal_message_and_leaves_the_others_unhandled() {
  let kit = ActorTestKit::new("JavaBuilderEquality");
  let probe = kit.create_test_probe::<&'static str>();
  let unhandled = kit.create_unhandled_message_probe();
  let reply = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::receive_message_partial(move |message: Object| {
    if message.downcast_ref::<&'static str>() != Some(&"message") {
      return PartialReceive::Unhandled(message);
    }
    reply.tell("got it");
    PartialReceive::Handled(Behaviors::same())
  }));

  actor.tell(object("another"));
  unhandled.receive_message();
  actor.tell(object(42_i32));
  unhandled.receive_message();
  actor.tell(object("message"));
  probe.expect_message("got it");
  unhandled.expect_no_message();
}

// `catchAny` (BehaviorBuilderTest.java:141-154, ReceiveBuilderTest.java:115-128).
#[test]
fn a_handler_without_arms_takes_a_message_of_any_type() {
  let kit = ActorTestKit::new("JavaBuilderAny");
  let probe = kit.create_test_probe::<Object>();
  let reply = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::receive_message_with_same(move |message: Object| reply.tell(message)));

  actor.tell(object("message"));
  assert_eq!(probe.receive_message().downcast_ref::<&'static str>(), Some(&"message"));
  actor.tell(object(42_i32));
  assert_eq!(probe.receive_message().downcast_ref::<i32>(), Some(&42));
}

/// `CounterMessage` with `Increase` and `Get` (`BehaviorBuilderTest.java:156-169`).
enum CounterMessage {
  Increase,
  Get(ActorRef<u32>),
}

fn immutable_counter(current_value: u32) -> Behavior<CounterMessage> {
  Behaviors::receive_message(move |message| match message {
    | CounterMessage::Increase => immutable_counter(current_value + 1),
    | CounterMessage::Get(sender) => {
      sender.tell(current_value);
      Behaviors::same()
    },
  })
}

fn mutable_counter() -> Behavior<CounterMessage> {
  Behaviors::setup(|_| {
    Behaviors::receive_mut_message_with_same(0, |current_value, message| match message {
      | CounterMessage::Increase => *current_value += 1,
      | CounterMessage::Get(sender) => sender.tell(*current_value),
    })
  })
}

fn assert_counts(system_name: &str, counter: Behavior<CounterMessage>) {
  let kit = ActorTestKit::new(system_name);
  let actor = kit.spawn(counter);
  let probe = kit.create_test_probe::<u32>();
  actor.tell(CounterMessage::Get(probe.actor_ref().clone()));
  probe.expect_message(0);
  actor.tell(CounterMessage::Increase);
  actor.tell(CounterMessage::Get(probe.actor_ref().clone()));
  probe.expect_message(1);
}

// `testImmutableCounter` (BehaviorBuilderTest.java:196-204).
#[test]
fn an_immutable_counter_counts_by_returning_its_next_behavior() {
  assert_counts("JavaBuilderImmutableCounter", immutable_counter(0));
}

// `testMutableCounter` (ReceiveBuilderTest.java:38-65), which the original only
// builds. This test also runs it.
#[test]
fn a_mutable_counter_counts_in_its_own_state() {
  assert_counts("JavaBuilderMutableCounter", mutable_counter());
}
