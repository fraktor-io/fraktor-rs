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

//! `ActorContext::ask` to a recipient that has already ended.
//!
//! Pekko builds the request and sends it although the ask has failed at once
//! (`AskPattern.scala:144-183`), so the request shows up as a dead letter.
//! `ActorContextAskSpec.scala:121-138` checks only the failure.

use std::time::Duration;

use fraktor_actor_kernel::kernel::routing::TimeoutException;
use fraktor_actor_typed::{actor_ref::ActorRef, behavior::Behaviors, context::ActorContext};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

#[derive(Clone, Debug)]
struct Question {
  reply_to: ActorRef<u32>,
}

/// Asks `target` once and hands the failure of the ask to `outcome`.
fn ask(kit: &ActorTestKit, target: &ActorRef<Question>, timeout: Duration, outcome: &TestProbe<String>) {
  let (target, outcome) = (target.clone(), outcome.actor_ref().clone());
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    ctx.ask(
      &target,
      timeout,
      |reply_to| Question { reply_to },
      |result: Result<u32, TimeoutException>| match result {
        | Ok(answer) => format!("answer {answer}"),
        | Err(error) => error.message().to_owned(),
      },
    );
    let outcome = outcome.clone();
    Behaviors::receive_message(move |message| {
      outcome.tell(message);
      Behaviors::same()
    })
  }));
}

/// A reference to an actor of `kit` that has ended.
fn stopped(kit: &ActorTestKit) -> ActorRef<Question> {
  let actor = kit.spawn(Behaviors::stopped::<Question>());
  kit.create_test_probe::<()>().expect_terminated(&actor);
  actor
}

/// Checks that the ask fails because of its recipient, and that the request is
/// one dead letter of `system` whose reply goes to dead letters as well.
fn assert_fails_and_sends(asker: &ActorTestKit, system: &ActorTestKit, target: &ActorRef<Question>, timeout: Duration) {
  let letters = system.create_dead_letter_probe();
  let outcome = asker.create_test_probe::<String>();

  ask(asker, target, timeout, &outcome);

  let failure = outcome.receive_message();
  assert!(failure.contains("had already been terminated"), "unexpected failure: {failure}");
  let letter = letters.receive_message();
  let reply_to = letter.with_message(|question: &Question| question.reply_to.clone()).expect("the request");
  assert_eq!(&letter.recipient().path(), target.path());
  assert_eq!(reply_to, system.system().dead_letters::<u32>());
  letters.expect_no_message();
  outcome.expect_no_message();
}

#[test]
fn an_ask_to_a_stopped_actor_sends_its_request_to_dead_letters() {
  let kit = ActorTestKit::new("ask-stopped");
  assert_fails_and_sends(&kit, &kit, &stopped(&kit), Duration::from_secs(3));
}

#[test]
fn an_ask_to_dead_letters_sends_its_request_there() {
  let kit = ActorTestKit::new("ask-dead-letters");
  let target = kit.system().dead_letters::<Question>();
  assert_fails_and_sends(&kit, &kit, &target, Duration::from_secs(3));
}

#[test]
fn an_ask_to_a_stopped_actor_of_another_system_sends_its_request_there() {
  let kit = ActorTestKit::new("ask-stopped-asker");
  let remote = ActorTestKit::new("ask-stopped-remote");
  assert_fails_and_sends(&kit, &remote, &stopped(&remote), Duration::from_secs(3));
}

#[test]
fn an_ask_without_a_timeout_reports_the_stopped_recipient_first_and_sends_its_request() {
  let kit = ActorTestKit::new("ask-stopped-zero");
  assert_fails_and_sends(&kit, &kit, &stopped(&kit), Duration::ZERO);
}
