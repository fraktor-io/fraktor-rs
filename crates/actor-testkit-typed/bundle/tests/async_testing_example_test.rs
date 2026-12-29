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
//! `actor-testkit-typed/src/test/java/jdocs/org/apache/pekko/actor/testkit/typed/javadsl/AsyncTestingExampleTest.java`.
//!
//! Covers all 5 upstream cases. `systemNameShouldComeFromTestClass` expects the
//! name of the test class, which upstream finds on the call stack
//! (`TestKitUtils.scala:35-65`). Rust has no test class, so the file of the
//! calling test stands for it, and the port expects the name of this file.

use std::{sync::Arc, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  pattern::{AskPattern, TypedAskFuture},
  scheduler::Scheduler,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestKitSettings};

const SYSTEM_NAME: &str = "AsyncTestingExampleTest";
const THIS_FILE: &str = "async_testing_example_test";

struct Ping {
  message: String,
  reply_to: ActorRef<Pong>,
}

impl Ping {
  fn new(message: &str, reply_to: &ActorRef<Pong>) -> Self {
    Self { message: message.to_owned(), reply_to: reply_to.clone() }
  }
}

#[derive(Debug, PartialEq)]
struct Pong {
  message: String,
}

impl Pong {
  fn new(message: &str) -> Self {
    Self { message: message.to_owned() }
  }
}

// AsyncTestingExampleTest.java L86-95: `Echo.create()`
fn echo() -> Behavior<Ping> {
  Behaviors::receive(|_, ping: Ping| {
    ping.reply_to.tell(Pong::new(&ping.message));
    Behaviors::same()
  })
}

// AsyncTestingExampleTest.java L102-110: `Message`
#[derive(Clone, Debug)]
struct Message {
  i: i32,
  reply_to: ActorRef<i32>,
}

// AsyncTestingExampleTest.java L112-133: `Producer`
struct Producer {
  scheduler: Arc<dyn Scheduler>,
  publisher: ActorRef<Message>,
}

impl Producer {
  fn produce(&self, messages: i32) {
    (0..messages).for_each(|i| drop(self.publish(i)));
  }

  fn publish(&self, i: i32) -> TypedAskFuture<i32> {
    let timeout = TestKitSettings::new().dilated(Duration::from_secs(3));
    AskPattern::ask(&self.publisher, timeout, self.scheduler.as_ref(), |reply_to| Message { i, reply_to })
  }
}

// AsyncTestingExampleTest.java L141-149: testVerifyingAResponse
#[test]
fn test_verifying_a_response() {
  let mut kit = ActorTestKit::new(SYSTEM_NAME);
  let pinger = kit.spawn_named(echo(), "ping");
  let probe = kit.create_test_probe::<Pong>();
  pinger.tell(Ping::new("hello", probe.actor_ref()));
  probe.expect_message(Pong::new("hello"));
  kit.shutdown_test_kit();
}

// AsyncTestingExampleTest.java L151-159: testVerifyingAResponseAnonymous
#[test]
fn test_verifying_a_response_anonymous() {
  let mut kit = ActorTestKit::new(SYSTEM_NAME);
  let pinger = kit.spawn(echo());
  let probe = kit.create_test_probe::<Pong>();
  pinger.tell(Ping::new("hello", probe.actor_ref()));
  probe.expect_message(Pong::new("hello"));
  kit.shutdown_test_kit();
}

// AsyncTestingExampleTest.java L161-176: testStoppingActors
#[test]
fn test_stopping_actors() {
  let mut kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<Pong>();
  let pinger1 = kit.spawn_named(echo(), "pinger");
  pinger1.tell(Ping::new("hello", probe.actor_ref()));
  probe.expect_message(Pong::new("hello"));
  kit.stop(&pinger1);

  // Immediately creating an actor with the same name.
  let pinger2 = kit.spawn_named(echo(), "pinger");
  pinger2.tell(Ping::new("hello", probe.actor_ref()));
  probe.expect_message(Pong::new("hello"));
  kit.stop_within(&pinger2, kit.test_kit_settings().dilated(Duration::from_secs(10)));
  kit.shutdown_test_kit();
}

// AsyncTestingExampleTest.java L178-205: testObserveMockedBehavior
#[test]
fn test_observe_mocked_behavior() {
  let mut kit = ActorTestKit::new(SYSTEM_NAME);

  // Simulate the happy path.
  let mocked_behavior = Behaviors::receive_message(|message: Message| {
    message.reply_to.tell(message.i);
    Behaviors::same()
  });
  let probe = kit.create_test_probe::<Message>();
  let mocked_publisher = kit.spawn(Behaviors::monitor(probe.actor_ref().clone(), mocked_behavior));

  // Test our component.
  let producer = Producer { scheduler: kit.system().scheduler(), publisher: mocked_publisher };
  let messages = 3;
  producer.produce(messages);

  // Verify expected behavior.
  for i in 0..messages {
    assert_eq!(probe.receive_message().i, i);
  }
  kit.shutdown_test_kit();
}

// AsyncTestingExampleTest.java L207-210: systemNameShouldComeFromTestClass
//
// The upstream `testKit` field (L48) takes its name from the call stack
// (`JUnitJupiterTestKitBuilder.scala:33`).
#[test]
fn system_name_should_come_from_test_class() {
  let mut kit = ActorTestKit::create();
  let name = kit.system().name().to_owned();
  kit.shutdown_test_kit();
  assert_eq!(name, THIS_FILE);
}
