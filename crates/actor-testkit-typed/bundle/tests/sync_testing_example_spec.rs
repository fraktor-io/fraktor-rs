// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0
//! `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/SyncTestingExampleSpec.scala`.
//!
//! The port has no HOCON configuration. A typed setup stands for the setting
//! `test.secret`, and the actor reads it from the setup of its system.

use std::{sync::OnceLock, time::Duration};

use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  logging::{LogLevel, LoggerOps},
};
use fraktor_testkit_typed::behavior_test_kit::{
  effect::{
    spawned::{Spawned, SpawnedAnonymous},
    Effect,
  },
  BehaviorTestKit, CapturedLogEvent, TestInbox,
};

// SyncTestingExampleSpec.scala L37-39: `childActor`
fn child_actor() -> Behavior<String> {
  static CHILD_ACTOR: OnceLock<Behavior<String>> = OnceLock::new();
  CHILD_ACTOR.get_or_init(|| Behaviors::receive_message(|_| Behaviors::same())).clone()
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

// SyncTestingExampleSpec.scala L44-53: `Hello.Command`
#[derive(Debug, PartialEq)]
enum Command {
  CreateAnonymousChild,
  CreateChild(&'static str),
  SayHelloToChild(&'static str),
  SayHelloToAnonymousChild,
  SayHello(ActorRef<String>),
  LogAndSayHello(ActorRef<String>),
  AskAQuestion(ActorRef<Question>),
  GotAnAnswer(String, ActorRef<Question>),
  NoAnswerFrom(ActorRef<Question>),
}

// SyncTestingExampleSpec.scala L55-90: `Hello()`. Its partial function is
// defined at every command.
fn hello() -> Behavior<Command> {
  Behaviors::receive(|context, command| {
    match command {
      | Command::CreateChild(name) => {
        context.spawn(child_actor(), name);
      },
      | Command::CreateAnonymousChild => {
        context.spawn_anonymous(child_actor());
      },
      | Command::SayHelloToChild(child_name) => {
        context.spawn(child_actor(), child_name).tell("hello".to_owned());
      },
      | Command::SayHelloToAnonymousChild => {
        context.spawn_anonymous(child_actor()).tell("hello stranger".to_owned());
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
            | Ok(answer) => Command::GotAnAnswer(answer.a, asked.clone()),
            | Err(_) => Command::NoAnswerFrom(asked.clone()),
          },
        );
      },
      | Command::GotAnAnswer(answer, from) => {
        context.log().info2("Got an answer [{}] from {}", answer, format!("{from:?}"));
      },
      | Command::NoAnswerFrom(from) => {
        context.log().info_n("Did not get an answer from {}", &[&format!("{from:?}")]);
      },
    }
    Behaviors::same()
  })
}

/// The setting `test.secret` of L228.
#[derive(Debug)]
struct TestSecret(&'static str);

impl Setup for TestSecret {}

// SyncTestingExampleSpec.scala L99-101: `ConfigAware.Command`
enum ConfigAwareCommand {
  GetTestSecret(ActorRef<String>),
  SpawnChild(ActorRef<ActorRef<ConfigAwareCommand>>),
}

// SyncTestingExampleSpec.scala L103-114: `ConfigAware()`
fn config_aware() -> Behavior<ConfigAwareCommand> {
  Behaviors::receive(|context, command| {
    match command {
      | ConfigAwareCommand::GetTestSecret(reply_to) => {
        let settings = context.system().settings();
        let secret = settings.setup().get::<TestSecret>().expect("the setup holds the secret");
        reply_to.tell(secret.0.to_owned());
      },
      | ConfigAwareCommand::SpawnChild(reply_to) => reply_to.tell(context.spawn_anonymous(config_aware())),
    }
    Behaviors::same()
  })
}

// SyncTestingExampleSpec.scala L125-131: "record spawning"
#[test]
fn typed_actor_synchronous_testing_must_record_spawning() {
  let mut test_kit = BehaviorTestKit::new(hello());
  test_kit.run(Command::CreateChild("child"));
  test_kit.expect_effect(&Effect::Spawned(Spawned::new(child_actor(), "child")));
}

// SyncTestingExampleSpec.scala L133-139: "record spawning anonymous"
#[test]
fn typed_actor_synchronous_testing_must_record_spawning_anonymous() {
  let mut test_kit = BehaviorTestKit::new(hello());
  test_kit.run(Command::CreateAnonymousChild);
  test_kit.expect_effect(&Effect::SpawnedAnonymous(SpawnedAnonymous::new(child_actor())));
}

// SyncTestingExampleSpec.scala L141-148: "record message sends"
#[test]
fn typed_actor_synchronous_testing_must_record_message_sends() {
  let mut test_kit = BehaviorTestKit::new(hello());
  let inbox = TestInbox::<String>::new();
  test_kit.run(Command::SayHello(inbox.actor_ref().clone()));
  inbox.expect_message("hello".to_owned());
}

// SyncTestingExampleSpec.scala L150-157: "send a message to a spawned child"
#[test]
fn typed_actor_synchronous_testing_must_send_a_message_to_a_spawned_child() {
  let mut test_kit = BehaviorTestKit::new(hello());
  test_kit.run(Command::SayHelloToChild("child"));
  let child_inbox = test_kit.child_inbox_named::<String>("child");
  child_inbox.expect_message("hello".to_owned());
}

// SyncTestingExampleSpec.scala L159-168: "send a message to an anonymous spawned child"
#[test]
fn typed_actor_synchronous_testing_must_send_a_message_to_an_anonymous_spawned_child() {
  let mut test_kit = BehaviorTestKit::new(hello());
  test_kit.run(Command::SayHelloToAnonymousChild);
  let child = test_kit.expect_effect_matching(|effect| match effect {
    | Effect::SpawnedAnonymous(spawned) => spawned.child_ref().cloned(),
    | _ => None,
  });

  let child_inbox = test_kit.child_inbox::<String>(&child.unsafe_upcast());
  child_inbox.expect_message("hello stranger".to_owned());
}

// SyncTestingExampleSpec.scala L170-177: "log a message to the logger"
#[test]
fn typed_actor_synchronous_testing_must_log_a_message_to_the_logger() {
  let mut test_kit = BehaviorTestKit::new(hello());
  let inbox = TestInbox::<String>::named("Inboxer");
  test_kit.run(Command::LogAndSayHello(inbox.actor_ref().clone()));
  assert_eq!(test_kit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Info, "Saying hello to Inboxer")]);
}

// SyncTestingExampleSpec.scala L179-224: "support the contextual ask pattern"
#[test]
fn typed_actor_synchronous_testing_must_support_the_contextual_ask_pattern() {
  let mut test_kit = BehaviorTestKit::new(hello());
  let askee = TestInbox::<Question>::new();
  let askee_ref = askee.actor_ref().clone();
  test_kit.run(Command::AskAQuestion(askee_ref.clone()));

  // The ask message is sent and can be inspected via the TestInbox. Its
  // reply-to address is not directly predictable.
  let question = askee.receive_message();
  assert_eq!(question.q, "do you know who I am?");

  // The particulars of the `context.ask` call are captured as an effect.
  let effect = test_kit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  test_kit.clear_log();

  // The returned effect can be used to complete or time out the ask at most once.
  effect.respond_with(&mut test_kit, Answer::new("I think I met you somewhere, sometime"));

  // Completing or timing out the ask is processed synchronously.
  assert_eq!(test_kit.log_entries().len(), 1);

  // The message, including the synthesized reply-to address, can be inspected from the effect.
  assert_eq!(effect.ask_message_cloned::<Question>(), Some(question));

  // The response adaptation can be tested as many times as you want without completing the ask.
  assert_eq!(
    effect.adapt_response(Answer::new("No.  Who are you?")),
    Command::GotAnAnswer("No.  Who are you?".to_owned(), askee_ref.clone())
  );
  assert_eq!(
    effect.adapt_response(Answer::new("Hey Joe!")),
    Command::GotAnAnswer("Hey Joe!".to_owned(), askee_ref.clone())
  );

  // ... as can the message sent on a timeout.
  assert_eq!(effect.adapt_timeout(), Command::NoAnswerFrom(askee_ref));

  // The response timeout can be inspected.
  assert_eq!(effect.response_timeout(), Duration::from_secs(10));
}

// SyncTestingExampleSpec.scala L226-245: "has access to the provided config"
#[test]
fn typed_actor_synchronous_testing_has_access_to_the_provided_config() {
  let setup = ActorSystemSetup::empty().with_setup(TestSecret("shhhhh"));
  let mut test_kit = BehaviorTestKit::with_setup(config_aware(), "root", setup);
  let inbox = TestInbox::named("Inboxer");
  test_kit.run(ConfigAwareCommand::GetTestSecret(inbox.actor_ref().clone()));
  inbox.expect_message("shhhhh".to_owned());

  // The port gives the reference of the child to an inbox of its type.
  let children = TestInbox::named("Children");
  test_kit.run(ConfigAwareCommand::SpawnChild(children.actor_ref().clone()));
  let child_test_kit = test_kit.child_test_kit(&children.receive_message());

  child_test_kit.run(ConfigAwareCommand::GetTestSecret(inbox.actor_ref().clone()));
  inbox.expect_message("shhhhh".to_owned());
}
