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
//! `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/AsyncTestingExampleSpec.scala`.
//!
//! All four cases are ported here. Each one shuts its own test kit down, as
//! `afterAll` (L148) does with the one the original's cases share.

use std::{sync::Arc, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  pattern::{AskPattern, TypedAskFuture},
  scheduler::Scheduler,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const SYSTEM_NAME: &str = "AsyncTestingExampleSpec";

struct Ping {
  message: String,
  response: ActorRef<Pong>,
}

#[derive(Debug, PartialEq)]
struct Pong {
  message: String,
}

fn ping(message: &str, response: &ActorRef<Pong>) -> Ping {
  Ping { message: message.to_owned(), response: response.clone() }
}

fn pong(message: &str) -> Pong {
  Pong { message: message.to_owned() }
}

// AsyncTestingExampleSpec.scala L45-49: `Echo()`
fn echo() -> Behavior<Ping> {
  Behaviors::receive_message(|Ping { message, response }| {
    response.tell(Pong { message });
    Behaviors::same()
  })
}

type Reply = Result<i32, String>;

// AsyncTestingExampleSpec.scala L54: `Message`
#[derive(Clone, Debug)]
struct Message {
  i: i32,
  reply_to: ActorRef<Reply>,
}

// AsyncTestingExampleSpec.scala L56-66: `Producer`
struct Producer {
  publisher: ActorRef<Message>,
  scheduler: Arc<dyn Scheduler>,
}

impl Producer {
  fn produce(&self, messages: i32, timeout: Duration) {
    (0..messages).for_each(|i| drop(self.publish(i, timeout)));
  }

  fn publish(&self, i: i32, timeout: Duration) -> TypedAskFuture<Reply> {
    AskPattern::ask(&self.publisher, timeout, self.scheduler.as_ref(), |reply_to| Message { i, reply_to })
  }
}

// AsyncTestingExampleSpec.scala L85-92: "support verifying a response"
#[test]
fn a_testkit_must_support_verifying_a_response() {
  let mut kit = ActorTestKit::new(SYSTEM_NAME);
  let pinger = kit.spawn_named(echo(), "ping");
  let probe = kit.create_test_probe::<Pong>();
  pinger.tell(ping("hello", probe.actor_ref()));
  probe.expect_message(pong("hello"));
  kit.shutdown_test_kit();
}

// AsyncTestingExampleSpec.scala L94-101: "support verifying a response - anonymous"
#[test]
fn a_testkit_must_support_verifying_a_response_anonymous() {
  let mut kit = ActorTestKit::new(SYSTEM_NAME);
  let pinger = kit.spawn(echo());
  let probe = kit.create_test_probe::<Pong>();
  pinger.tell(ping("hello", probe.actor_ref()));
  probe.expect_message(pong("hello"));
  kit.shutdown_test_kit();
}

// AsyncTestingExampleSpec.scala L103-118: "be able to stop actors under test"
#[test]
fn a_testkit_must_be_able_to_stop_actors_under_test() {
  let mut kit = ActorTestKit::new(SYSTEM_NAME);
  // Will fail with 'name not unique' if the first actor is not fully stopped.
  let probe = kit.create_test_probe::<Pong>();
  let pinger1 = kit.spawn_named(echo(), "pinger");
  pinger1.tell(ping("hello", probe.actor_ref()));
  probe.expect_message(pong("hello"));
  kit.stop(&pinger1);

  // Immediately creating an actor with the same name.
  let pinger2 = kit.spawn_named(echo(), "pinger");
  pinger2.tell(ping("hello", probe.actor_ref()));
  probe.expect_message(pong("hello"));
  kit.stop_within(&pinger2, kit.test_kit_settings().dilated(Duration::from_secs(10)));
  kit.shutdown_test_kit();
}

// AsyncTestingExampleSpec.scala L120-144: "support observing mocked behavior"
#[test]
fn a_testkit_must_support_observing_mocked_behavior() {
  let mut kit = ActorTestKit::new(SYSTEM_NAME);

  // Simulate the happy path.
  let mocked_behavior = Behaviors::receive_message(|message: Message| {
    message.reply_to.tell(Ok(message.i));
    Behaviors::same()
  });
  let probe = kit.create_test_probe::<Message>();
  let mocked_publisher = kit.spawn(Behaviors::monitor(probe.actor_ref().clone(), mocked_behavior));

  // Test our component.
  let producer = Producer { publisher: mocked_publisher, scheduler: kit.system().scheduler() };
  let messages = 3;
  producer.produce(messages, kit.test_kit_settings().default_timeout());

  // Verify expected behavior.
  for i in 0..messages {
    assert_eq!(probe.receive_message().i, i);
  }
  kit.shutdown_test_kit();
}
