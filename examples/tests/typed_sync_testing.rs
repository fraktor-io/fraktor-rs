// SPDX-License-Identifier: Apache-2.0

//! Synchronous typed actor testing examples using `BehaviorTestKit` and `TestInbox`.
//!
//! Teaches:
//! - Testing typed behaviors synchronously without starting an `ActorSystem`
//! - Asserting child spawns (`Effect::Spawned`, `Effect::SpawnedAnonymous`)
//! - Inspecting messages sent to `TestInbox` and child inboxes
//! - Capturing log entries and testing contextual `ask` (`Effect::AskInitiated`)
//!
//! Pekko v2.0.0 reference:
//! - `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/SyncTestingExampleSpec.scala`
//!   (`#child`, `#under-test`, `#test-child`, `#test-anonymous-child`, `#test-message`,
//!   `#test-child-message`, `#test-child-message-anonymous`, `#test-check-logging`,
//!   `#test-contextual-ask`)
//!
//! Run:
//! `cargo test -p fraktor-examples --test integration typed_sync_testing`

use std::time::Duration;

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  logging::LogLevel,
};
use fraktor_testkit_typed::behavior_test_kit::{
  effect::spawned::{Spawned, SpawnedAnonymous},
  effect::Effect,
  BehaviorTestKit, CapturedLogEvent, TestInbox,
};

fn child_actor() -> Behavior<String> {
  Behaviors::receive_message(|_msg: String| Behaviors::same())
}

mod hello {
  use std::time::Duration;

  use fraktor_actor_typed_kernel::{
    actor_ref::ActorRef,
    behavior::{Behavior, Behaviors},
  };

  #[derive(Clone, Debug, PartialEq, Eq)]
  pub(super) struct Question {
    pub(super) q: String,
    pub(super) reply_to: ActorRef<Answer>,
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  pub(super) struct Answer {
    pub(super) a: String,
  }

  #[derive(Debug, PartialEq, Eq)]
  pub(super) enum Command {
    CreateAnonymousChild,
    CreateChild(String),
    SayHelloToChild(String),
    SayHelloToAnonymousChild,
    SayHello(ActorRef<String>),
    LogAndSayHello(ActorRef<String>),
    AskAQuestion(ActorRef<Question>),
    GotAnAnswer { answer: String, from: ActorRef<Question> },
    NoAnswerFrom(ActorRef<Question>),
  }

  pub(super) fn behavior(child: Behavior<String>) -> Behavior<Command> {
    Behaviors::receive(move |ctx, command: Command| match command {
      | Command::CreateChild(name) => {
        let _spawned = ctx.spawn(child.clone(), &name);
        Behaviors::same()
      },
      | Command::CreateAnonymousChild => {
        let _spawned = ctx.spawn_anonymous(child.clone());
        Behaviors::same()
      },
      | Command::SayHelloToChild(child_name) => {
        let spawned = ctx.spawn(child.clone(), &child_name);
        spawned.tell("hello".to_string());
        Behaviors::same()
      },
      | Command::SayHelloToAnonymousChild => {
        let spawned = ctx.spawn_anonymous(child.clone());
        spawned.tell("hello stranger".to_string());
        Behaviors::same()
      },
      | Command::SayHello(who) => {
        who.tell("hello".to_string());
        Behaviors::same()
      },
      | Command::LogAndSayHello(who) => {
        ctx.log().info(&format!("Saying hello to {}", who.path().name()));
        who.tell("hello".to_string());
        Behaviors::same()
      },
      | Command::AskAQuestion(who) => {
        let target = who.clone();
        ctx.ask(
          &who,
          Duration::from_secs(10),
          |reply_to| Question { q: "do you know who I am?".to_string(), reply_to },
          move |result| match result {
            | Ok(answer) => Command::GotAnAnswer { answer: answer.a, from: target.clone() },
            | Err(_) => Command::NoAnswerFrom(target.clone()),
          },
        );
        Behaviors::same()
      },
      | Command::GotAnAnswer { answer, from } => {
        ctx.log().info(&format!("Got an answer [{answer}] from {}", from.path().name()));
        Behaviors::same()
      },
      | Command::NoAnswerFrom(from) => {
        ctx.log().info(&format!("Did not get an answer from {}", from.path().name()));
        Behaviors::same()
      },
    })
  }
}

#[test]
fn records_named_child_spawn() {
  let child = child_actor();
  let mut test_kit = BehaviorTestKit::new(hello::behavior(child.clone()));
  test_kit.run(hello::Command::CreateChild("child".to_string()));
  test_kit.expect_effect(&Effect::Spawned(Spawned::new(child, "child")));
}

#[test]
fn records_anonymous_child_spawn() {
  let child = child_actor();
  let mut test_kit = BehaviorTestKit::new(hello::behavior(child.clone()));
  test_kit.run(hello::Command::CreateAnonymousChild);
  test_kit.expect_effect(&Effect::SpawnedAnonymous(SpawnedAnonymous::new(child)));
}

#[test]
fn records_message_sends_to_inbox() {
  let mut test_kit = BehaviorTestKit::new(hello::behavior(child_actor()));
  let inbox: TestInbox<String> = TestInbox::new();
  test_kit.run(hello::Command::SayHello(inbox.actor_ref().clone()));
  inbox.expect_message("hello".to_string());
}

#[test]
fn sends_message_to_named_spawned_child() {
  let mut test_kit = BehaviorTestKit::new(hello::behavior(child_actor()));
  test_kit.run(hello::Command::SayHelloToChild("child".to_string()));
  let child_inbox = test_kit.child_inbox_named::<String>("child");
  child_inbox.expect_message("hello".to_string());
}

#[test]
fn sends_message_to_anonymous_spawned_child() {
  let mut test_kit = BehaviorTestKit::new(hello::behavior(child_actor()));
  test_kit.run(hello::Command::SayHelloToAnonymousChild);
  let child_name = test_kit.expect_effect_matching(|effect| match effect {
    | Effect::SpawnedAnonymous(spawned) => spawned.child_ref().map(|r| r.path().name().to_string()),
    | _ => None,
  });
  let child_inbox = test_kit.child_inbox_named::<String>(&child_name);
  child_inbox.expect_message("hello stranger".to_string());
}

#[test]
fn captures_log_entries() {
  let mut test_kit = BehaviorTestKit::new(hello::behavior(child_actor()));
  let inbox: TestInbox<String> = TestInbox::named("Inboxer");
  test_kit.run(hello::Command::LogAndSayHello(inbox.actor_ref().clone()));
  assert_eq!(test_kit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Info, "Saying hello to Inboxer")]);
}

#[test]
fn supports_contextual_ask_pattern() {
  let mut test_kit = BehaviorTestKit::new(hello::behavior(child_actor()));
  let askee: TestInbox<hello::Question> = TestInbox::named("askee");
  test_kit.run(hello::Command::AskAQuestion(askee.actor_ref().clone()));

  let question = askee.receive_message();
  assert_eq!(question.q, "do you know who I am?");

  let ask_effect = test_kit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  test_kit.clear_log();
  ask_effect.respond_with(&mut test_kit, hello::Answer { a: "I think I met you somewhere, sometime".to_string() });

  assert_eq!(test_kit.log_entries().len(), 1);
  assert_eq!(
    test_kit.log_entries()[0],
    CapturedLogEvent::new(LogLevel::Info, "Got an answer [I think I met you somewhere, sometime] from askee")
  );

  let sent_question = ask_effect.ask_message_cloned::<hello::Question>();
  assert_eq!(sent_question.as_ref().map(|q| q.q.as_str()), Some("do you know who I am?"));

  let adapted = ask_effect.adapt_response(hello::Answer { a: "Hey Joe!".to_string() });
  assert_eq!(adapted, hello::Command::GotAnAnswer { answer: "Hey Joe!".to_string(), from: askee.actor_ref().clone() });

  let timeout_adapted = ask_effect.adapt_timeout();
  assert_eq!(timeout_adapted, hello::Command::NoAnswerFrom(askee.actor_ref().clone()));
  assert_eq!(ask_effect.response_timeout(), Duration::from_secs(10));
}
