// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ActorRefIgnoreSpec.scala`.
//!
//! Covers all 6 upstream cases for `IgnoreActorRef` / `ActorSystem::ignore_ref`.

use std::{error::Error, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::{pattern::AskError, timing::timeout::Timeout};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::{classic::ClassicActorRefOps, typed::TypedActorRefOps},
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Clone, Debug)]
struct Request {
  reply_to: ActorRef<i32>,
}

/// Actor behavior that counts requests and replies with the running count.
///
/// Mirrors `askMeActorBehavior` (`ActorRefIgnoreSpec.scala:37-47`).
fn ask_me_actor_behavior() -> Behavior<Request> {
  fn internal_behavior(counter: i32) -> Behavior<Request> {
    Behaviors::receive_message(move |request: Request| {
      let new_counter = counter + 1;
      request.reply_to.tell(new_counter);
      internal_behavior(new_counter)
    })
  }

  internal_behavior(0)
}

/// Actor that asks `ask_me_ref` at bootstrap and forwards the answer to `probe`.
///
/// Mirrors `behavior` (`ActorRefIgnoreSpec.scala:53-65`).
fn ask_forward_behavior(ask_me_ref: ActorRef<Request>, probe: ActorRef<i32>, ask_timeout: Duration) -> Behavior<i32> {
  Behaviors::setup(move |context: &mut dyn ActorContext<i32>| {
    context.ask(
      &ask_me_ref,
      ask_timeout,
      |reply_to| Request { reply_to },
      |res: Result<i32, Arc<dyn Error + Send + Sync>>| match res {
        | Ok(res) => res,
        | Err(ex) => panic!("ask failed: {ex}"),
      },
    );

    let reply_probe = probe.clone();
    Behaviors::receive_message(move |num| {
      reply_probe.tell(num);
      Behaviors::same()
    })
  })
}

// IgnoreActorRef instance should "ignore all incoming messages" (ActorRefIgnoreSpec.scala:69-84).
#[test]
fn ignore_actor_ref_instance_should_ignore_all_incoming_messages() {
  let mut kit = ActorTestKit::new("ActorRefIgnoreSpec");
  let dead_letters = kit.create_dead_letter_probe();
  let ask_me_ref = kit.spawn(ask_me_actor_behavior());

  let probe = kit.create_test_probe_named::<i32>("response-probe");
  ask_me_ref.tell(Request { reply_to: probe.actor_ref().clone() });
  probe.expect_message(1);

  // Replies sent to ignore_ref are silently discarded without reaching probe or dead letters.
  ask_me_ref.tell(Request { reply_to: kit.system().ignore_ref() });
  probe.expect_no_message();

  // The counter still incremented for the ignored reply.
  ask_me_ref.tell(Request { reply_to: probe.actor_ref().clone() });
  probe.expect_message(3);

  dead_letters.expect_no_message();
  kit.shutdown_test_kit();
}

// IgnoreActorRef instance should "make a Future timeout when used in a 'ask'"
// (ActorRefIgnoreSpec.scala:87-101).
#[test]
fn ignore_actor_ref_instance_should_make_a_future_timeout_when_used_in_an_ask() {
  let mut kit = ActorTestKit::new("ActorRefIgnoreSpec");
  let settings = kit.test_kit_settings();
  let ask_timeout = Timeout::new(settings.dilated(Duration::from_millis(500)));
  let wait_timeout = settings.dilated(Duration::from_secs(1));
  let ask_me_ref = kit.spawn(ask_me_actor_behavior());

  let ignore_ref = kit.system().ignore_ref::<i32>();
  let classic_target = ask_me_ref.to_classic().expect("spawned typed actor adapts to classic");
  let future = classic_target.ask_with_reply_to(move |_| Request { reply_to: ignore_ref }, ask_timeout);

  let outcome = future.try_await_result(wait_timeout);
  assert!(matches!(outcome, Err(AskError::AskTimedOut(_))), "expected AskTimedOut, got {outcome:?}");
  kit.shutdown_test_kit();
}

// IgnoreActorRef instance should "ignore messages when used in actor-to-actor interaction ('ask')"
// (ActorRefIgnoreSpec.scala:104-119).
#[test]
fn ignore_actor_ref_instance_should_ignore_messages_when_used_in_actor_to_actor_interaction_ask() {
  let mut kit = ActorTestKit::new("ActorRefIgnoreSpec");
  let ask_timeout = kit.test_kit_settings().dilated(Duration::from_secs(1));
  let probe = kit.create_test_probe_named::<i32>("probe-response");

  // Prove the ask-forwarding actor works with a real target.
  let ask_me_ref = kit.spawn(ask_me_actor_behavior());
  let _worker = kit.spawn(ask_forward_behavior(ask_me_ref, probe.actor_ref().clone(), ask_timeout));
  probe.expect_message(1);

  // Asking ignore_ref yields no reply to probe.
  let ignore_ref = kit.system().ignore_ref::<Request>();
  let _ignored_worker = kit.spawn(ask_forward_behavior(ignore_ref, probe.actor_ref().clone(), ask_timeout));
  probe.expect_no_message();
  kit.shutdown_test_kit();
}

// IgnoreActorRef instance should "be watchable from another actor without throwing an exception"
// (ActorRefIgnoreSpec.scala:121-139).
#[test]
fn ignore_actor_ref_instance_should_be_watchable_from_another_actor_without_throwing_an_exception() {
  let mut kit = ActorTestKit::new("ActorRefIgnoreSpec");
  let probe = kit.create_test_probe_named::<String>("probe-response");
  let probe_ref = probe.actor_ref().clone();
  let ignore_ref = kit.system().ignore_ref::<String>();

  let forward_message_ref = Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    ctx.watch(&ignore_ref);

    let unwatch_ref = ignore_ref.clone();
    let reply_probe = probe_ref.clone();
    Behaviors::receive(move |ctx, text: String| {
      if text == "unwatch" {
        ctx.unwatch(&unwatch_ref);
      }
      reply_probe.tell(text);
      Behaviors::same()
    })
  });

  let actor_ref = kit.spawn(forward_message_ref);
  actor_ref.tell(String::from("abc"));
  probe.expect_message(String::from("abc"));

  actor_ref.tell(String::from("unwatch"));
  probe.expect_message(String::from("unwatch"));
  probe.expect_no_message();
  kit.shutdown_test_kit();
}

// IgnoreActorRef instance should "be a singleton" (ActorRefIgnoreSpec.scala:141-150).
#[test]
fn ignore_actor_ref_instance_should_be_a_singleton() {
  let mut kit = ActorTestKit::new("ActorRefIgnoreSpec");

  let string_first = kit.system().ignore_ref::<String>();
  let string_second = kit.system().ignore_ref::<String>();
  assert_eq!(string_first, string_second, "using the same type");
  assert_eq!(string_first.to_classic(), string_second.to_classic(), "same classic singleton for same type");

  let int_ref = kit.system().ignore_ref::<i32>();
  assert_eq!(string_first, int_ref, "using different types");
  assert_eq!(string_first.to_classic(), int_ref.to_classic(), "same classic singleton for different types");

  let direct = ActorRef::<String>::ignore();
  assert_eq!(direct, string_first, "ActorRef::ignore matches ActorSystem::ignore_ref");
  assert_eq!(direct.to_classic(), string_first.to_classic());
  assert_eq!(string_first.path().to_string(), "fraktor://local/ignore");
  assert_eq!(string_first.uid(), 0);
  kit.shutdown_test_kit();
}

// IgnoreActorRef instance should "be adaptable back and forth to classic"
// (ActorRefIgnoreSpec.scala:152-154).
#[test]
fn ignore_actor_ref_instance_should_be_adaptable_back_and_forth_to_classic() {
  let mut kit = ActorTestKit::new("ActorRefIgnoreSpec");
  let dead_letters = kit.create_dead_letter_probe();

  let original = kit.system().ignore_ref::<String>();
  let classic = original.to_classic().expect("ignore_ref adapts to classic");
  assert!(!classic.is_terminated(), "IgnoreActorRef is never terminated");
  let round_tripped: ActorRef<String> = classic.to_typed();

  assert_eq!(round_tripped, original);
  assert_eq!(round_tripped.to_classic(), Some(classic));
  assert_eq!(round_tripped.path().to_string(), "fraktor://local/ignore");
  assert_eq!(round_tripped.uid(), 0);

  round_tripped.tell(String::from("ignored"));
  dead_letters.expect_no_message();
  kit.shutdown_test_kit();
}
