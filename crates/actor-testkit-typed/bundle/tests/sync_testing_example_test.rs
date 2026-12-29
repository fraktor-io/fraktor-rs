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

//! Port of Pekko v2.0.0
//! `actor-testkit-typed/src/test/java/jdocs/org/apache/pekko/actor/testkit/typed/javadsl/SyncTestingExampleTest.java`.
//!
//! The port has no HOCON configuration, and the empty setup stands for
//! `BehaviorTestKit.applicationTestConfig()`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  logging::{LogLevel, LoggerOps},
};
use fraktor_testkit_typed::behavior_test_kit::{effect::Effect, BehaviorTestKit, CapturedLogEvent, TestInbox};

// SyncTestingExampleTest.java L39-43: `Child.create()`
fn child() -> Behavior<String> {
  Behaviors::receive(|_, _| Behaviors::same())
}

#[derive(Clone, Debug, PartialEq)]
struct Question {
  q: &'static str,
  reply_to: ActorRef<Answer>,
}

struct Answer {
  a: String,
}

impl Answer {
  fn new(a: &str) -> Self {
    Self { a: a.to_owned() }
  }
}

// SyncTestingExampleTest.java L50-72: `Hello.Command`
#[derive(Debug)]
enum Command {
  CreateAChild(&'static str),
  CreateAnAnonymousChild,
  SayHelloToChild(&'static str),
  SayHelloToAnonymousChild,
  SayHello(ActorRef<String>),
  LogAndSayHello(ActorRef<String>),
  AskAQuestion(ActorRef<Question>),
  GotAnAnswer { answer: String, from: ActorRef<Question> },
  NoAnswerFrom(ActorRef<Question>),
}

// SyncTestingExampleTest.java L78-160: `Hello.create()`
fn hello() -> Behavior<Command> {
  Behaviors::setup(|_| Behaviors::receive(on_command))
}

fn on_command(context: &mut dyn ActorContext<Command>, command: Command) -> Behavior<Command> {
  match command {
    | Command::CreateAChild(child_name) => {
      context.spawn(child(), child_name);
    },
    | Command::CreateAnAnonymousChild => {
      context.spawn_anonymous(child());
    },
    | Command::SayHelloToChild(child_name) => {
      context.spawn(child(), child_name).tell("hello".to_owned());
    },
    | Command::SayHelloToAnonymousChild => {
      context.spawn_anonymous(child()).tell("hello stranger".to_owned());
    },
    | Command::SayHello(who) => who.tell("hello".to_owned()),
    | Command::LogAndSayHello(who) => {
      context.log().info_n("Saying hello to {}", &[&who.path().name()]);
      who.tell("hello".to_owned());
    },
    | Command::AskAQuestion(who) => {
      let asked = who.clone();
      context.ask(
        &who,
        Duration::from_secs(10),
        |reply_to| Question { q: "do you know who I am?", reply_to },
        move |response: Result<Answer, _>| match response {
          | Ok(answer) => Command::GotAnAnswer { answer: answer.a, from: asked.clone() },
          | Err(_) => Command::NoAnswerFrom(asked.clone()),
        },
      );
    },
    | Command::GotAnAnswer { answer, from } => {
      context.log().info2("Got an answer[{}] from {}", answer, format!("{from:?}"));
    },
    | Command::NoAnswerFrom(whom) => {
      context.log().info_n("Did not get an answer from {}", &[&format!("{whom:?}")]);
    },
  }
  Behaviors::same()
}

// SyncTestingExampleTest.java L164-171: testSpawning
#[test]
fn test_spawning() {
  let mut test = BehaviorTestKit::new(hello());
  test.run(Command::CreateAChild("child"));
  let child_name = test.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.child_name().to_owned()),
    | _ => None,
  });
  assert_eq!(child_name, "child");
}

// SyncTestingExampleTest.java L173-180: testSpawningAnonymous
#[test]
fn test_spawning_anonymous() {
  let mut test = BehaviorTestKit::new(hello());
  test.run(Command::CreateAnAnonymousChild);
  test.expect_effect_matching(|effect| matches!(effect, Effect::SpawnedAnonymous(_)).then_some(()));
}

// SyncTestingExampleTest.java L182-190: testRecodingMessageSend
#[test]
fn test_recoding_message_send() {
  let mut test = BehaviorTestKit::new(hello());
  let inbox = TestInbox::<String>::new();
  test.run(Command::SayHello(inbox.actor_ref().clone()));
  inbox.expect_message("hello".to_owned());
}

// SyncTestingExampleTest.java L192-200: testMessageToChild
#[test]
fn test_message_to_child() {
  let mut test_kit = BehaviorTestKit::new(hello());
  test_kit.run(Command::SayHelloToChild("child"));
  let child_inbox = test_kit.child_inbox_named::<String>("child");
  child_inbox.expect_message("hello".to_owned());
}

// SyncTestingExampleTest.java L202-211: testMessageToAnonymousChild
#[test]
fn test_message_to_anonymous_child() {
  let mut test_kit = BehaviorTestKit::new(hello());
  test_kit.run(Command::SayHelloToAnonymousChild);
  // Anonymous actors are created as: $a $b etc.
  let child_inbox = test_kit.child_inbox_named::<String>("$a");
  child_inbox.expect_message("hello stranger".to_owned());
}

// SyncTestingExampleTest.java L213-231: testCheckLogging
#[test]
fn test_check_logging() {
  let mut test = BehaviorTestKit::new(hello());
  let inbox = TestInbox::<String>::named("Inboxer");
  test.run(Command::LogAndSayHello(inbox.actor_ref().clone()));

  let all_log_entries = test.log_entries();
  assert_eq!(all_log_entries.len(), 1);
  let expected_log_event = CapturedLogEvent::with_details(LogLevel::Info, "Saying hello to Inboxer", None, None);
  assert_eq!(all_log_entries[0], expected_log_event);
}

// SyncTestingExampleTest.java L233-275: testSupportContextualAsk
#[test]
fn test_support_contextual_ask() {
  let mut test = BehaviorTestKit::new(hello());
  let askee = TestInbox::<Question>::new();
  test.run(Command::AskAQuestion(askee.actor_ref().clone()));

  // The reply-to address in the message is not a priori predictable, so it
  // should not be asserted against.
  let question = askee.receive_message();
  assert_eq!(question.q, "do you know who I am?");

  // Retrieve a description of the performed ask.
  let effect = test.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  test.clear_log();

  // The effect can be used to complete or time out the ask at most once.
  effect.respond_with(&mut test, Answer::new("I think I met you somewhere, sometime"));

  // Completing or timing out the ask is processed synchronously.
  assert_eq!(test.log_entries().len(), 1);

  // The message, including the synthesized reply-to, can be inspected from the effect.
  assert_eq!(effect.ask_message_cloned::<Question>(), Some(question));

  // The response adaptation can be tested as many times as you want without completing the ask.
  match effect.adapt_response(Answer::new("No.  Who are you?")) {
    | Command::GotAnAnswer { answer, .. } => assert_eq!(answer, "No.  Who are you?"),
    | other => panic!("expected GotAnAnswer but got {other:?}"),
  }

  // ... as can the message sent on a timeout.
  assert!(matches!(effect.adapt_timeout(), Command::NoAnswerFrom(_)));

  // The response timeout is captured.
  assert_eq!(effect.response_timeout().as_secs(), 10);
}

// SyncTestingExampleTest.java L277-283: `testWithAppTestCfg`
#[test]
fn test_with_app_test_cfg() {
  let test = BehaviorTestKit::with_setup(hello(), "hello", ActorSystemSetup::empty());
  assert!(test.is_alive());
}
