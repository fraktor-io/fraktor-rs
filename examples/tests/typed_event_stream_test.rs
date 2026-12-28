// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Integration tests for `fraktor_examples::typed_event_stream`.
//!
//! Run:
//! `cargo test -p fraktor-examples --test typed_event_stream_test`

use fraktor_actor_kernel::kernel::actor::{dead_letter::SuppressedDeadLetter, Dropped as ClassicDropped};
use fraktor_actor_typed_kernel::{adapter::typed::TypedActorRefOps, behavior::Behaviors};
use fraktor_examples::typed_event_stream::{
  all_dead_letter_listener, dead_letter_listener, unhandled_worker, DemoMessage,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn dead_letter_listener_unwraps_typed_dead_letter_payload() {
  let mut kit = ActorTestKit::new("typed-event-stream-dead-letter-test");
  let stopped = kit.spawn_named(Behaviors::empty::<DemoMessage>(), "stopped-worker");
  kit.stop(&stopped);

  let observer = kit.create_test_probe::<String>();
  let ready = kit.create_test_probe::<()>();
  drop(kit.spawn_named(
    dead_letter_listener(observer.actor_ref().clone(), ready.actor_ref().clone()),
    "dead-letter-listener",
  ));
  ready.receive_message();

  stopped.tell(DemoMessage::new("order-42"));
  observer.expect_message(String::from("DeadLetter to (stopped-worker) with message: order-42"));

  kit.shutdown_test_kit();
}

#[test]
fn all_dead_letter_listener_receives_all_four_all_dead_letters_subclasses() {
  let mut kit = ActorTestKit::new("typed-event-stream-all-dead-letters-test");
  let stopped = kit.spawn_named(Behaviors::empty::<DemoMessage>(), "stopped-worker");
  kit.stop(&stopped);
  let unhandled = kit.spawn_named(unhandled_worker(), "unhandled-worker");

  let observer = kit.create_test_probe::<String>();
  let ready = kit.create_test_probe::<()>();
  drop(kit.spawn_named(
    all_dead_letter_listener(observer.actor_ref().clone(), ready.actor_ref().clone()),
    "all-dead-letter-listener",
  ));
  ready.receive_message();

  stopped.tell(DemoMessage::new("order-1"));
  observer.expect_message(String::from("AllDeadLetters::DeadLetter to (stopped-worker) message=order-1"));

  let recipient = stopped.to_classic().expect("real typed actor has a classic ref");
  let sender = kit.system().classic().dead_letters();
  kit.system().classic().event_stream().publish(ClassicDropped::new(
    DemoMessage::new("drop-1"),
    "mailbox full",
    None,
    recipient.clone(),
  ));
  observer
    .expect_message(String::from("AllDeadLetters::Dropped to (stopped-worker) message=drop-1 reason=mailbox full"));

  kit.system().classic().event_stream().publish(SuppressedDeadLetter::new(
    DemoMessage::new("heartbeat-1"),
    sender,
    recipient,
  ));
  observer.expect_message(String::from("AllDeadLetters::SuppressedDeadLetter to (stopped-worker) message=heartbeat-1"));

  unhandled.tell(DemoMessage::new("ignored-1"));
  observer.expect_message(String::from("AllDeadLetters::UnhandledMessage to (unhandled-worker) message=<moved>"));

  kit.shutdown_test_kit();
}
