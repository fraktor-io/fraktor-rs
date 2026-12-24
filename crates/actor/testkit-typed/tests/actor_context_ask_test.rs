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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/javadsl/ActorContextAskTest.java`.
//!
//! fraktor has one `ActorContext`, so the Java DSL's `ask` and `askWithStatus`
//! are the same `ask` and `ask_with_status` the Scala port uses. Their function
//! takes the `Result` of the ask where the Java DSL passes `(value, exception)`
//! with one of the two `null`.

use std::{error::Error, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::{pattern::ErrorMessage, routing::TimeoutException};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  pattern::StatusReply,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, TestException, TestKitSettings};

const SYSTEM_NAME: &str = "ActorContextAskTest";

type Throwable = Arc<dyn Error + Send + Sync>;

#[derive(Clone, Debug)]
struct Ping {
  reply_to: ActorRef<Pong>,
}

#[derive(Clone, Debug)]
struct Pong;

/// What the `TestProbe<Object>` of a status case receives: `PingWithStatus`,
/// or what the asking actor reports.
#[derive(Clone, Debug)]
enum Seen {
  PingWithStatus { reply_to: ActorRef<StatusReply<Pong>> },
  Report(String),
}

/// `Duration.ofSeconds(3)`, the response timeout of every case.
fn response_timeout() -> Duration {
  TestKitSettings::new().dilated(Duration::from_secs(3))
}

/// `throwable.getClass().getName()` for the classes the cases expect. A
/// `dyn Error` does not know the name of its type.
fn class_name(throwable: &(dyn Error + Send + Sync + 'static)) -> &'static str {
  if throwable.is::<ErrorMessage>() {
    "StatusReply$ErrorMessage"
  } else if throwable.is::<TestException>() {
    "TestException"
  } else {
    "neither ErrorMessage nor TestException"
  }
}

/// `probe.expectMessageClass(PingWithStatus.class).replyTo`.
fn expect_ping_with_status(probe: &TestProbe<Seen>) -> ActorRef<StatusReply<Pong>> {
  match probe.receive_message() {
    | Seen::PingWithStatus { reply_to } => reply_to,
    | Seen::Report(text) => panic!("expected PingWithStatus, got the report {text:?}"),
  }
}

/// `probe.expectMessage(expected)` for a report of the asking actor.
fn expect_report(probe: &TestProbe<Seen>, expected: &str) {
  match probe.receive_message() {
    | Seen::Report(text) => assert_eq!(text, expected),
    | Seen::PingWithStatus { .. } => panic!("expected the report {expected:?}, got a second PingWithStatus"),
  }
}

// `provideASafeAsk` (ActorContextAskTest.java:49-84).
#[test]
fn provide_a_safe_ask() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let ping_pong = kit.spawn(Behaviors::receive(|_context, message: Ping| {
    message.reply_to.tell(Pong);
    Behaviors::same()
  }));
  let probe = kit.create_test_probe::<Result<Pong, TimeoutException>>();
  let probe_ref = probe.actor_ref().clone();

  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<Result<Pong, TimeoutException>>| {
    context.ask(&ping_pong, response_timeout(), |reply_to| Ping { reply_to }, |outcome| outcome);

    let probe_ref = probe_ref.clone();
    Behaviors::receive_message(move |message| {
      probe_ref.tell(message);
      Behaviors::same()
    })
  }));

  let message = probe.receive_message();
  assert!(matches!(message, Ok(Pong)), "expected Pong, got {message:?}");
}

// `askWithStatusUnwrapsSuccess` (ActorContextAskTest.java:94-124).
#[test]
fn ask_with_status_unwraps_success() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<Seen>();
  let probe_ref = probe.actor_ref().clone();

  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<Pong>| {
    context.ask_with_status(
      &probe_ref,
      response_timeout(),
      |reply_to| Seen::PingWithStatus { reply_to },
      |outcome: Result<Pong, Throwable>| outcome.unwrap_or_else(|failure| panic!("{failure}")),
    );

    let probe_ref = probe_ref.clone();
    Behaviors::receive_message(move |Pong| {
      probe_ref.tell(Seen::Report("got pong".to_owned()));
      Behaviors::same()
    })
  }));

  expect_ping_with_status(&probe).tell(StatusReply::success(Pong));
  expect_report(&probe, "got pong");
}

/// `exceptionCapturingBehavior` (ActorContextAskTest.java:126-151).
fn exception_capturing_behavior(probe: ActorRef<Seen>) -> Behavior<Throwable> {
  Behaviors::setup(move |context: &mut dyn ActorContext<Throwable>| {
    context.ask_with_status(
      &probe,
      response_timeout(),
      |reply_to| Seen::PingWithStatus { reply_to },
      |outcome: Result<Pong, Throwable>| match outcome {
        | Ok(Pong) => panic!("did not expect pong"),
        | Err(failure) => failure,
      },
    );

    let probe = probe.clone();
    Behaviors::receive_message(move |throwable: Throwable| {
      probe.tell(Seen::Report(format!("got error: {}, {throwable}", class_name(&*throwable))));
      Behaviors::same()
    })
  })
}

// `askWithStatusUnwrapsErrorMessages` (ActorContextAskTest.java:153-161).
#[test]
fn ask_with_status_unwraps_error_messages() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<Seen>();
  kit.spawn(exception_capturing_behavior(probe.actor_ref().clone()));

  expect_ping_with_status(&probe).tell(StatusReply::error_message("boho"));
  expect_report(&probe, "got error: StatusReply$ErrorMessage, boho");
}

// `askWithStatusUnwrapsErrorCustomExceptions` (ActorContextAskTest.java:163-172).
#[test]
fn ask_with_status_unwraps_error_custom_exceptions() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<Seen>();
  kit.spawn(exception_capturing_behavior(probe.actor_ref().clone()));

  expect_ping_with_status(&probe).tell(StatusReply::error(TestException::new("boho")));
  expect_report(&probe, "got error: TestException, boho");
}
