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
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/eventstream/EventStreamSuperClassDocTest.java`.
//!
//! The variants of `AllDeadLetters` stand for the subclasses that the
//! original tells apart with `isAssignableFrom`. Upstream starts the listener
//! as the guardian and shuts the system down. The port also publishes one
//! event of each subclass in between and checks what the listener logs.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetter, SuppressedDeadLetter},
  logging::LogLevel,
  Dropped, UnhandledMessage,
};
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors},
  eventstream::{AllDeadLetters, EventStream},
  logging::LoggerOps,
};
use fraktor_testkit_typed::logging_test_kit::LoggingTestKit;

const HOLDS_A_STRING: &str = "the event holds a string";

/// `Command` and its `AllDeadLettersWrapper`
/// (`EventStreamSuperClassDocTest.java:51-63`).
enum Command {
  AllDeadLettersWrapper(AllDeadLetters),
}

/// `AllDeadLettersListenerBehavior` (`EventStreamSuperClassDocTest.java:65-133`).
fn all_dead_letters_listener() -> Behavior<Command> {
  Behaviors::setup(|context| {
    let message_adapter = context.message_adapter(Command::AllDeadLettersWrapper);
    context.system().event_stream().tell(EventStream::subscribe::<AllDeadLetters>(message_adapter));

    Behaviors::receive(|context, Command::AllDeadLettersWrapper(all_dead_letters)| {
      let log = context.log();
      match all_dead_letters {
        | AllDeadLetters::DeadLetter(dead_letter) => {
          log.info_n(
            "DeadLetter: sender ({}) to recipient ({}) with message: {}",
            &[
              &dead_letter.sender().path().name(),
              &dead_letter.recipient().path().name(),
              &dead_letter.with_message(String::clone).expect(HOLDS_A_STRING),
            ],
          );
        },
        | AllDeadLetters::Dropped(dropped) => {
          log.info_n(
            "Dropped: sender ({}) to recipient ({}) with message: {}, reason: {}",
            &[
              &dropped.sender().expect("the dropped message has a sender").path().name(),
              &dropped.recipient().path().name(),
              &dropped.with_message(String::clone).expect(HOLDS_A_STRING),
              &dropped.reason(),
            ],
          );
        },
        | AllDeadLetters::SuppressedDeadLetter(suppressed_dead_letter) => {
          log.trace_n(
            "SuppressedDeadLetter: sender ({}) to recipient ({}) with message: {}",
            &[
              &suppressed_dead_letter.sender().path().name(),
              &suppressed_dead_letter.recipient().path().name(),
              &suppressed_dead_letter.with_message(String::clone).expect(HOLDS_A_STRING),
            ],
          );
        },
        | AllDeadLetters::UnhandledMessage(unhandled_message) => {
          log.info_n(
            "UnhandledMessage: sender ({}) to recipient ({}) with message: {}",
            &[
              &unhandled_message.sender().path().name(),
              &unhandled_message.recipient().path().name(),
              &unhandled_message.with_message(String::clone).expect(HOLDS_A_STRING),
            ],
          );
        },
      }
      Behaviors::same()
    })
  })
}

// `listenToDeadLetters` (`EventStreamSuperClassDocTest.java:41-48`)
#[test]
fn listen_to_dead_letters() {
  let mut system =
    ActorSystem::new(all_dead_letters_listener(), "AllDeadLettersListener", Arc::new(ChannelBoundary::new()));
  system.run_until_idle();

  let event_stream = system.classic().event_stream();
  // The listener logs suppressed dead letters at trace level.
  event_stream.set_log_level(LogLevel::Debug);
  let sender = system.classic().dead_letters();
  let recipient = system.guardian().to_classic().expect("the guardian has a classic reference");
  LoggingTestKit::info("DeadLetter: sender (deadLetters) to recipient (user) with message: dead").expect(
    &system,
    || {
      event_stream.publish(DeadLetter::new(String::from("dead"), sender.clone(), recipient.clone()));
    },
  );
  LoggingTestKit::info("Dropped: sender (deadLetters) to recipient (user) with message: old, reason: gone bad").expect(
    &system,
    || {
      event_stream.publish(Dropped::new(String::from("old"), "gone bad", Some(sender.clone()), recipient.clone()));
    },
  );
  LoggingTestKit::trace("SuppressedDeadLetter: sender (deadLetters) to recipient (user) with message: quiet")
    .expect(&system, || {
      event_stream.publish(SuppressedDeadLetter::new(String::from("quiet"), sender.clone(), recipient.clone()))
    });
  LoggingTestKit::info("UnhandledMessage: sender (deadLetters) to recipient (user) with message: odd")
    .expect(&system, || {
      event_stream.publish(UnhandledMessage::new(String::from("odd"), sender.clone(), recipient.clone()))
    });

  system.close().expect("the system shuts down");
}
