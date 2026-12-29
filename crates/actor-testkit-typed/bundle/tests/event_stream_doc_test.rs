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

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/eventstream/EventStreamDocTest.java`.
//!
//! Upstream starts the listener as the guardian and shuts the system down.
//! The port also sends a dead letter in between and checks what the listener
//! logs.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  eventstream::{DeadLetter, EventStream},
  logging::LoggerOps,
};
use fraktor_testkit_typed::logging_test_kit::LoggingTestKit;

/// `Command` and its `DeadLetterWrapper` (`EventStreamDocTest.java:46-58`).
enum Command {
  DeadLetterWrapper(DeadLetter),
}

/// `DeadLetterListenerBehavior` (`EventStreamDocTest.java:60-94`).
fn dead_letter_listener() -> Behavior<Command> {
  Behaviors::setup(|context| {
    let message_adapter = context.message_adapter(Command::DeadLetterWrapper);
    context.system().event_stream().tell(EventStream::subscribe::<DeadLetter>(message_adapter));

    Behaviors::receive(|context, Command::DeadLetterWrapper(dead_letter)| {
      let message = dead_letter.with_message(String::clone).expect("the dead letter holds a string");
      context.log().info_n(
        "Dead letter received from sender ({}) to recipient ({}) with message: {}",
        &[&dead_letter.sender().path().name(), &dead_letter.recipient().path().name(), &message],
      );
      Behaviors::same()
    })
  })
}

// `listenToDeadLetters` (`EventStreamDocTest.java:36-43`)
#[test]
fn listen_to_dead_letters() {
  let mut system = ActorSystem::new(dead_letter_listener(), "DeadLetterListener", Arc::new(ChannelBoundary::new()));
  system.run_until_idle();

  LoggingTestKit::info(
    "Dead letter received from sender (deadLetters) to recipient (deadLetters) with message: undelivered",
  )
  .expect(&system, || system.dead_letters().tell(String::from("undelivered")));

  system.close().expect("the system shuts down");
}
