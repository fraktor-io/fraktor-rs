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

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashBufferSpec.scala.

use std::panic::{self, AssertUnwindSafe};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{error::BehaviorProtocolError, Behavior, Behaviors},
  context::ActorContext,
  stash::{StashBuffer, StashOverflowError},
};
use fraktor_testkit_typed::behavior_test_kit::{stubbed::StubbedActorContext, TestInbox};

fn context() -> StubbedActorContext<String> {
  StubbedActorContext::new("StashBufferSpec")
}

fn text(value: &str) -> String {
  value.to_owned()
}

fn identity(message: String) -> String {
  message
}

// Appends each message to the state, and replies with the state on "get".
fn collecting(state: String, value_inbox: ActorRef<String>) -> Behavior<String> {
  Behaviors::receive(move |_: &mut dyn ActorContext<String>, message: String| {
    if message == "get" {
      value_inbox.tell(state.clone());
      Behaviors::same()
    } else {
      collecting(state.clone() + &message, value_inbox.clone())
    }
  })
}

// A StashBuffer must "answer empty correctly".
#[test]
fn a_stash_buffer_must_answer_empty_correctly() {
  let buffer = StashBuffer::<String>::new(10);
  assert!(buffer.is_empty());
  assert!(!buffer.non_empty());
  buffer.stash(text("m1"));
  assert!(!buffer.is_empty());
  assert!(buffer.non_empty());
}

// A StashBuffer must "append and drop".
#[test]
fn a_stash_buffer_must_append_and_drop() {
  let mut context = context();
  let buffer = StashBuffer::<String>::new(10);
  assert_eq!(buffer.size(), 0);
  buffer.stash(text("m1"));
  assert_eq!(buffer.size(), 1);
  buffer.stash(text("m2"));
  assert_eq!(buffer.size(), 2);
  let m1 = buffer.head();
  assert_eq!(m1.as_deref(), Some("m1"));
  assert_eq!(buffer.size(), 2);
  buffer.unstash(&mut context, Behaviors::ignore(), 1, identity);
  assert_eq!(buffer.size(), 1);
  assert_eq!(m1.as_deref(), Some("m1"));
  let m2 = buffer.head();
  assert_eq!(m2.as_deref(), Some("m2"));
  buffer.unstash(&mut context, Behaviors::ignore(), 1, identity);
  assert_eq!(buffer.size(), 0);
  // Pekko's `head` throws NoSuchElementException here.
  assert_eq!(buffer.head(), None);
  assert_eq!(buffer.size(), 0);
}

// A StashBuffer must "enforce capacity".
#[test]
fn a_stash_buffer_must_enforce_capacity() {
  let buffer = StashBuffer::<String>::new(3);
  buffer.stash(text("m1"));
  buffer.stash(text("m2"));
  buffer.stash(text("m3"));
  let overflow = StashOverflowError::new::<String>(3);
  let thrown = panic::catch_unwind(AssertUnwindSafe(|| {
    buffer.stash(text("m4"));
  }))
  .expect_err("stash into a full buffer must fail");
  assert_eq!(thrown.downcast_ref::<String>().map(String::as_str), Some(overflow.message()));
  // Pekko checks that the failure is also its Java DSL's exception; fraktor
  // has one type, which `try_stash` returns.
  assert_eq!(buffer.try_stash(text("m4")), Err(overflow));
  assert_eq!(buffer.size(), 3);
}

// A StashBuffer must "process elements in the right order".
#[test]
fn a_stash_buffer_must_process_elements_in_the_right_order() {
  let mut context = context();
  let buffer = StashBuffer::<String>::new(10);
  buffer.stash(text("m1"));
  buffer.stash(text("m2"));
  buffer.stash(text("m3"));
  let mut sb1 = String::new();
  buffer.for_each(|message| sb1.push_str(message));
  assert_eq!(sb1, "m1m2m3");
  buffer.unstash(&mut context, Behaviors::ignore(), 1, identity);
  let mut sb2 = String::new();
  buffer.for_each(|message| sb2.push_str(message));
  assert_eq!(sb2, "m2m3");
}

// A StashBuffer must "answer 'exists' and 'contains' correctly".
#[test]
fn a_stash_buffer_must_answer_exists_and_contains_correctly() {
  let buffer = StashBuffer::<String>::new(10);
  buffer.stash(text("m1"));
  buffer.stash(text("m2"));

  assert!(buffer.contains(&text("m1")));
  assert!(buffer.exists(|message| message == "m2"));

  assert!(!buffer.contains(&text("m3")));
  assert!(!buffer.exists(|message| message == "m4"));
}

// A StashBuffer must "unstash to returned behaviors".
#[test]
fn a_stash_buffer_must_unstash_to_returned_behaviors() {
  let mut context = context();
  let buffer = StashBuffer::<String>::new(10);
  buffer.stash(text("m1"));
  buffer.stash(text("m2"));
  buffer.stash(text("m3"));
  buffer.stash(text("get"));

  let value_inbox = TestInbox::<String>::new();
  buffer.unstash_all(&mut context, collecting(String::new(), value_inbox.actor_ref().clone()));
  value_inbox.expect_message(text("m1m2m3"));
  assert!(buffer.is_empty());
}

// A StashBuffer must "undefer returned behaviors when unstashing".
#[test]
fn a_stash_buffer_must_undefer_returned_behaviors_when_unstashing() {
  fn behavior(state: String, value_inbox: ActorRef<String>) -> Behavior<String> {
    Behaviors::receive(move |_: &mut dyn ActorContext<String>, message: String| {
      if message == "get" {
        value_inbox.tell(state.clone());
        Behaviors::same()
      } else {
        let next = state.clone() + &message;
        let value_inbox = value_inbox.clone();
        Behaviors::setup(move |_: &mut dyn ActorContext<String>| behavior(next.clone(), value_inbox.clone()))
      }
    })
  }

  let mut context = context();
  let buffer = StashBuffer::<String>::new(10);
  buffer.stash(text("m1"));
  buffer.stash(text("m2"));
  buffer.stash(text("m3"));
  buffer.stash(text("get"));

  let value_inbox = TestInbox::<String>::new();
  buffer.unstash_all(&mut context, behavior(String::new(), value_inbox.actor_ref().clone()));
  value_inbox.expect_message(text("m1m2m3"));
  assert!(buffer.is_empty());
}

// A StashBuffer must "be able to stash while unstashing".
#[test]
fn a_stash_buffer_must_be_able_to_stash_while_unstashing() {
  fn behavior(state: String, value_inbox: ActorRef<String>, buffer: StashBuffer<String>) -> Behavior<String> {
    Behaviors::receive(move |_: &mut dyn ActorContext<String>, message: String| {
      if message == "get" {
        value_inbox.tell(state.clone());
        Behaviors::same()
      } else if message == "m2" {
        buffer.stash(text("m2"));
        Behaviors::same()
      } else {
        behavior(state.clone() + &message, value_inbox.clone(), buffer.clone())
      }
    })
  }

  let mut context = context();
  let buffer = StashBuffer::<String>::new(10);
  buffer.stash(text("m1"));
  buffer.stash(text("m2"));
  buffer.stash(text("m3"));
  buffer.stash(text("get"));

  let value_inbox = TestInbox::<String>::new();
  // It's only supposed to unstash the messages that are in the buffer when
  // the call is made, not unstash new messages added to the buffer while
  // unstashing.
  let b2 = buffer.unstash_all(&mut context, behavior(String::new(), value_inbox.actor_ref().clone(), buffer.clone()));
  value_inbox.expect_message(text("m1m3"));
  assert_eq!(buffer.size(), 1);
  assert_eq!(buffer.head().as_deref(), Some("m2"));

  buffer.unstash_all(&mut context, b2);
  assert_eq!(buffer.size(), 1);
  assert_eq!(buffer.head().as_deref(), Some("m2"));
}

// A StashBuffer must "unstash at most the number of messages in the buffer".
#[test]
fn a_stash_buffer_must_unstash_at_most_the_number_of_messages_in_the_buffer() {
  fn behavior(state: String, value_inbox: ActorRef<String>, buffer: StashBuffer<String>) -> Behavior<String> {
    Behaviors::receive(move |_: &mut dyn ActorContext<String>, message: String| {
      if message == "get" {
        value_inbox.tell(state.clone());
        Behaviors::same()
      } else if message == "m2" {
        buffer.stash(text("m4"));
        buffer.stash(text("get"));
        Behaviors::same()
      } else {
        behavior(state.clone() + &message, value_inbox.clone(), buffer.clone())
      }
    })
  }

  let mut context = context();
  let buffer = StashBuffer::<String>::new(10);
  buffer.stash(text("m1"));
  buffer.stash(text("m2"));
  buffer.stash(text("m3"));
  buffer.stash(text("get"));

  let value_inbox = TestInbox::<String>::new();
  // unstash will only process at most the number of messages in the buffer
  // when the call is made, any newly added messages have to be processed by
  // another unstash call.
  let b2 = buffer.unstash(
    &mut context,
    behavior(String::new(), value_inbox.actor_ref().clone(), buffer.clone()),
    20,
    identity,
  );
  value_inbox.expect_message(text("m1m3"));
  assert_eq!(buffer.size(), 2);
  assert_eq!(buffer.head().as_deref(), Some("m4"));

  buffer.unstash(&mut context, b2, 20, identity);
  value_inbox.expect_message(text("m1m3m4"));
  assert_eq!(buffer.size(), 0);
}

// A StashBuffer must "clear".
#[test]
fn a_stash_buffer_must_clear() {
  let buffer = StashBuffer::<String>::new(10);
  buffer.stash(text("m1"));
  buffer.stash(text("m2"));
  buffer.clear();
  assert_eq!(buffer.size(), 0);
  buffer.stash(text("m3"));
  assert_eq!(buffer.size(), 1);
}

// A StashBuffer must "be able to clear while unstashing".
#[test]
fn a_stash_buffer_must_be_able_to_clear_while_unstashing() {
  fn behavior(state: String, value_inbox: ActorRef<String>, buffer: StashBuffer<String>) -> Behavior<String> {
    Behaviors::receive(move |_: &mut dyn ActorContext<String>, message: String| {
      if message == "get" {
        value_inbox.tell(state.clone());
        Behaviors::same()
      } else if message == "clear" {
        buffer.clear();
        Behaviors::same()
      } else {
        behavior(state.clone() + &message, value_inbox.clone(), buffer.clone())
      }
    })
  }

  let mut context = context();
  let buffer = StashBuffer::<String>::new(10);
  buffer.stash(text("m1"));
  buffer.stash(text("m2"));
  buffer.stash(text("clear"));
  buffer.stash(text("m3"));

  let value_inbox = TestInbox::<String>::new();
  let b2 = buffer.unstash_all(&mut context, behavior(String::new(), value_inbox.actor_ref().clone(), buffer.clone()));
  assert_eq!(buffer.size(), 0);

  buffer.stash(text("get"));
  buffer.unstash_all(&mut context, b2);
  // clear called before processing m3 so not included
  value_inbox.expect_message(text("m1m2"));
}

// A StashBuffer must "fail quick on invalid start behavior".
#[test]
fn a_stash_buffer_must_fail_quick_on_invalid_start_behavior() {
  let mut context = context();
  let stash = StashBuffer::<String>::new(10);
  stash.stash(text("one"));
  let error =
    stash.try_unstash_all(&mut context, Behaviors::unhandled()).expect_err("unhandled cannot start an unstash");
  assert_eq!(error.downcast_ref::<BehaviorProtocolError>(), Some(&BehaviorProtocolError::UnhandledUnstashStart));
}

// A StashBuffer must "answer thruthfully about its capacity".
#[test]
fn a_stash_buffer_must_answer_truthfully_about_its_capacity() {
  let capacity = 42;
  let stash = StashBuffer::<String>::new(capacity);

  assert_eq!(stash.capacity(), capacity);
}
