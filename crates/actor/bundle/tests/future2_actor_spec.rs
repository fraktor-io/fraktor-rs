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

//! Ported from Pekko's `org.apache.pekko.dataflow.Future2ActorSpec`
//! (`actor-tests/src/test/scala/org/apache/pekko/dataflow/Future2Actor.scala`).

use core::error::Error;
use core::fmt;
use core::future::{ready, Future};
use std::panic::panic_any;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{pipe, pipe_to, AskError};
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;

/// The error type of a future that does not fail.
#[derive(Debug)]
struct NeverFails;

impl fmt::Display for NeverFails {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("never fails")
  }
}

impl Error for NeverFails {}

struct EmptyBehavior;

impl Actor for EmptyBehavior {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    context.unhandled(message);
    Ok(())
  }
}

/// Pipes a future to the sender, as the actor of `Future2Actor.scala:52-57`.
struct PipesToSender;

impl Actor for PipesToSender {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let (sender, myself, dispatcher) = (context.sender(), context.self_ref(), context.dispatcher());
    match message.downcast_ref::<&str>() {
      | Some(&"do") => {
        pipe_to(future_of(31), &sender, myself, dispatcher);
      },
      | Some(&"ex") => {
        let throws = async { panic_any("AssertionError") as Result<i32, NeverFails> };
        pipe_to(throws, &sender, myself, dispatcher);
      },
      | _ => context.unhandled(message),
    }
    Ok(())
  }
}

fn future_of(value: i32) -> impl Future<Output = Result<i32, NeverFails>> + Send {
  ready(Ok(value))
}

/// `expectMsgAllOf(1.second, values: _*)`.
fn expect_all_of(spec: &mut FraktorSpec, values: &[i32]) {
  let max = spec.test_kit_settings().default_timeout().duration();
  let received = spec.test_kit_mut().receive_n(values.len(), max);
  let mut received: Vec<i32> =
    received.iter().map(|message| *message.downcast_ref::<i32>().expect("the piped value")).collect();
  let mut expected = values.to_vec();
  received.sort_unstable();
  expected.sort_unstable();
  assert_eq!(received, expected);
}

fn last_sender(spec: &mut FraktorSpec) -> ActorRef {
  spec.test_kit_mut().last_message().expect("a message has arrived").sender().clone()
}

// The Future2Actor bridge must: support convenient sending to multiple destinations
#[test]
fn supports_convenient_sending_to_multiple_destinations() {
  let mut spec = FraktorSpec::new("Future2ActorSpec");
  let (test_actor, no_sender) = (spec.test_actor(), spec.system().dead_letters());
  pipe_to(future_of(42), &test_actor, no_sender.clone(), spec.system().execution_context())
    .pipe_to(&test_actor, no_sender);
  expect_all_of(&mut spec, &[42, 42]);
}

// The Future2Actor bridge must: support convenient sending to multiple destinations with implicit sender
#[test]
fn supports_convenient_sending_to_multiple_destinations_with_implicit_sender() {
  let mut spec = FraktorSpec::new("Future2ActorSpec");
  let some_actor = spec.system_mut().actor_of(Props::new(|| EmptyBehavior));
  let test_actor = spec.test_actor();
  pipe_to(future_of(42), &test_actor, some_actor.clone(), spec.system().execution_context())
    .pipe_to(&test_actor, some_actor.clone());
  expect_all_of(&mut spec, &[42, 42]);
  assert_eq!(last_sender(&mut spec), some_actor);
}

// The Future2Actor bridge must: support convenient sending with explicit sender
#[test]
fn supports_convenient_sending_with_explicit_sender() {
  let mut spec = FraktorSpec::new("Future2ActorSpec");
  let some_actor = spec.system_mut().actor_of(Props::new(|| EmptyBehavior));
  let test_actor = spec.test_actor();
  pipe(future_of(42), spec.system().execution_context()).to(&test_actor, some_actor.clone());
  expect_all_of(&mut spec, &[42]);
  assert_eq!(last_sender(&mut spec), some_actor);
}

// The Future2Actor bridge must: support reply via sender
#[test]
fn supports_reply_via_sender() {
  let mut spec = FraktorSpec::new("Future2ActorSpec");
  let actor = spec.system_mut().actor_of(Props::new(|| PipesToSender));
  let timeout = spec.test_kit_settings().default_timeout().duration();

  let reply = actor.ask_with_timeout("do", Timeout::new(timeout)).await_result(timeout);
  assert_eq!(reply.downcast_ref::<i32>(), Some(&31));

  // The Scala future boxes the thrown `AssertionError` in an `ExecutionException`. Here the
  // failure of the ask is the panic itself.
  let failure = actor.ask_with_timeout("ex", Timeout::new(timeout)).try_await_result(timeout);
  let Err(AskError::Failed(cause)) = failure else {
    panic!("the ask fails with the panic of the future");
  };
  assert!(cause.to_string().contains("AssertionError"), "the cause is the panic: {cause}");
}
