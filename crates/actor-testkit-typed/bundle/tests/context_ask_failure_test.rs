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

use std::{any, error::Error, fmt, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::Status, message::Message, pattern::NonPositiveAskTimeoutError, routing::TimeoutError,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef, behavior::Behaviors, context::ActorContext, pattern::StatusReply,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use crate::support::SchedulerClock;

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
    | Err(failure) if failure.is::<TimeoutError>() => "timeout",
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

/// Asks a recipient that never answers with a factory that takes `building`
/// on the clock of the scheduler, and returns the text of the failure.
fn timeout_text(name: &str, timeout: Duration, building: Duration) -> String {
  let (kit, clock) = SchedulerClock::kit(name);
  let kit = Arc::new(kit);
  let target = kit.create_test_probe::<String>();
  let probe = kit.create_test_probe::<String>();
  let (asked, outcome) = (target.actor_ref().clone(), probe.actor_ref().clone());
  let (weak_kit, factory_clock) = (Arc::downgrade(&kit), clock.clone());
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let (kit, clock) = (weak_kit.clone(), factory_clock.clone());
    ctx.ask(
      &asked,
      timeout,
      move |reply_to: ActorRef<String>| {
        clock.elapse(&kit.upgrade().expect("the test holds the kit"), building);
        let address = reply_to.classic_ref().expect("the reply reference of the kernel");
        assert_eq!(address.is_terminated(), building > timeout, "the deadline ends the reply address");
        "question".to_owned()
      },
      |result: Result<String, Failure>| result.unwrap_or_else(|failure| failure.to_string()),
    );
    let outcome = outcome.clone();
    Behaviors::receive_message(move |message| {
      outcome.tell(message);
      Behaviors::same()
    })
  }));
  SchedulerClock::run_until_idle(&kit);
  assert_eq!(target.receive_message(), "question", "the question is sent, also when it is late");
  clock.elapse_and_run(&kit, timeout * 2);
  probe.receive_message()
}

/// The timer starts before the factory runs, with the class name `"unknown"`
/// (`AskPattern.scala:161`, `AskSupport.scala:728`). The name of the question
/// is set once the factory returns (`AskPattern.scala:178-183`), and the timer
/// reads it when it fires (`AskSupport.scala:731`). So a question that is made
/// after the deadline has no name in the failure (#3284).
#[test]
fn a_timeout_names_the_question_only_when_it_was_built_before_the_deadline() {
  let timeout = Duration::from_millis(50);

  let in_time = timeout_text("ask-failure-built-in-time", timeout, Duration::ZERO);
  assert!(in_time.contains(&format!("Message of type [{}].", any::type_name::<String>())), "{in_time}");

  let late = timeout_text("ask-failure-built-late", timeout, timeout * 2);
  assert!(late.starts_with("Ask timed out on ["), "{late}");
  assert!(late.contains("after [50 ms]. Message of type [unknown]."), "{late}");
}
