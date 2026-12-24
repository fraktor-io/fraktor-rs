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

//! The type of the failure that `ActorContext::ask_with_status` and
//! `ActorContext::ask` hand to their function (#2521).
//!
//! Pekko pipes the future of the ask to the actor, whose function gets a
//! `Try[Res]` with whatever failed the future (`ActorContextImpl.scala:230-243`,
//! `:281-283`): a `TimeoutException` for a recipient that has ended or that
//! does not answer, an `IllegalArgumentException` for a timeout that is not
//! positive (`AskPattern.scala:140-158`), and the exception of a
//! `Status.Failure` that the recipient sends.

use std::{error::Error, fmt, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::Status, message::Message, pattern::NonPositiveAskTimeoutError, routing::TimeoutException,
};
use fraktor_actor_typed::{actor_ref::ActorRef, behavior::Behaviors, context::ActorContext, pattern::StatusReply};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

type Failure = Arc<dyn Error + Send + Sync>;

#[derive(Clone, Debug)]
struct Question(ActorRef<StatusReply<u32>>);

/// An error whose text cannot be made.
#[derive(Debug)]
struct Unprintable;

impl fmt::Display for Unprintable {
  fn fmt(&self, _formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    panic!("no text")
  }
}

impl Error for Unprintable {}

fn name_of(result: Result<u32, Failure>) -> String {
  let name = match result {
    | Ok(_) => "answer",
    | Err(failure) if failure.is::<TimeoutException>() => "timeout",
    | Err(failure) if failure.is::<NonPositiveAskTimeoutError>() => "illegal argument",
    | Err(failure) if failure.is::<Unprintable>() => "the failure of the recipient",
    | Err(_) => "another failure",
  };
  name.to_owned()
}

/// Asks `target` with status, and returns what the asker gets.
fn outcome(kit: &ActorTestKit, target: &ActorRef<Question>, timeout: Duration) -> String {
  let probe = kit.create_test_probe::<String>();
  let (target, outcome) = (target.clone(), probe.actor_ref().clone());
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    ctx.ask_with_status(&target, timeout, Question, name_of);
    let outcome = outcome.clone();
    Behaviors::receive_message(move |message| {
      outcome.tell(message);
      Behaviors::same()
    })
  }));
  probe.receive_message()
}

#[test]
fn a_timeout_of_zero_is_an_illegal_argument_and_the_request_is_sent() {
  let kit = ActorTestKit::new("ask-failure-zero");
  let target = kit.create_test_probe::<Question>();
  assert_eq!(outcome(&kit, target.actor_ref(), Duration::ZERO), "illegal argument");
  let Question(reply_to) = target.receive_message();
  assert_eq!(reply_to, kit.system().dead_letters::<StatusReply<u32>>());
}

#[test]
fn a_recipient_that_does_not_answer_is_a_timeout() {
  let kit = ActorTestKit::new("ask-failure-timeout");
  let target = kit.create_test_probe::<Question>();
  let timeout = kit.test_kit_settings().dilated(Duration::from_millis(10));
  assert_eq!(outcome(&kit, target.actor_ref(), timeout), "timeout");
}

#[test]
fn a_recipient_that_has_ended_is_a_timeout_also_with_a_timeout_of_zero() {
  let kit = ActorTestKit::new("ask-failure-ended");
  let target = kit.spawn(Behaviors::stopped::<Question>());
  kit.create_test_probe::<()>().expect_terminated(&target);
  for timeout in [Duration::ZERO, Duration::from_secs(3)] {
    let letters = kit.create_dead_letter_probe();
    assert_eq!(outcome(&kit, &target, timeout), "timeout");
    assert!(letters.receive_message().with_message(|_: &Question| ()).is_some(), "the request is sent");
  }
}

/// The asker gets the failure itself. Nothing makes its text in between, so a
/// text that panics does not fail the asker.
#[test]
fn a_failure_that_the_recipient_sends_reaches_the_asker_as_it_is() {
  let kit = ActorTestKit::new("ask-failure-status");
  let target = kit.spawn(Behaviors::receive_message(|Question(reply_to)| {
    let reply_to = reply_to.classic_ref().expect("the reply reference of the kernel");
    reply_to.tell(Message::new(Status::failure(Unprintable)), reply_to.no_sender());
    Behaviors::same()
  }));
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  assert_eq!(outcome(&kit, &target, timeout), "the failure of the recipient");
}
