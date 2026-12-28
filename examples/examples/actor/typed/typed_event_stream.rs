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

//! Typed `EventStream` dead-letter and superclass (`AllDeadLetters`) listeners.
//!
//! Teaches:
//! - Subscribing a typed actor to `DeadLetter` events and unwrapping typed payloads via
//!   `fraktor_actor_typed_kernel::eventstream::DeadLetter::with_message` (`#listen-to-dead-letters`)
//! - Subscribing to the `AllDeadLetters` superclass channel to handle `DeadLetter`, `Dropped`,
//!   `SuppressedDeadLetter`, and `UnhandledMessage` (`#listen-to-super-class`)
//! - Bridging kernel `EventStream` deliveries into a typed behavior using `TypedActorContextOps`
//!
//! The actors live in `fraktor_examples::typed_event_stream`, so this example and its tests
//! run the same code.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamDocSpec.
//! scala` (`#listen-to-dead-letters`, `#listen-to-super-class`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_event_stream`

use std::io::{self, Write};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::dead_letter::SuppressedDeadLetter;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Dropped as ClassicDropped;
use fraktor_actor_typed_kernel::{adapter::typed::TypedActorRefOps, behavior::Behaviors};
use fraktor_examples::{
  run_example,
  typed_event_stream::{all_dead_letter_listener, dead_letter_listener, unhandled_worker, DemoMessage},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-event-stream", setup);

  let stopped_target = kit.spawn_named(Behaviors::empty::<DemoMessage>(), "stopped-worker");
  kit.stop(&stopped_target);
  let unhandled_target = kit.spawn_named(unhandled_worker(), "unhandled-worker");

  // 1. #listen-to-dead-letters
  let dead_observer = kit.create_test_probe::<String>();
  let dead_ready = kit.create_test_probe::<()>();
  drop(kit.spawn_named(
    dead_letter_listener(dead_observer.actor_ref().clone(), dead_ready.actor_ref().clone()),
    "dead-letter-listener",
  ));
  dead_ready.receive_message();

  // 2. #listen-to-super-class
  let all_observer = kit.create_test_probe::<String>();
  let all_ready = kit.create_test_probe::<()>();
  drop(kit.spawn_named(
    all_dead_letter_listener(all_observer.actor_ref().clone(), all_ready.actor_ref().clone()),
    "all-dead-letter-listener",
  ));
  all_ready.receive_message();

  // Trigger a typed DeadLetter (observed by both listeners)
  stopped_target.tell(DemoMessage::new("order-1"));
  writeln!(out, "[dead-letter-listener] {}", dead_observer.receive_message())?;
  writeln!(out, "[all-dead-letter-listener] {}", all_observer.receive_message())?;

  // Trigger a Dropped event on EventStream
  let recipient = stopped_target.to_classic().expect("real typed actor has a classic ref");
  let sender = kit.system().classic().dead_letters();
  kit.system().classic().event_stream().publish(ClassicDropped::new(
    DemoMessage::new("drop-1"),
    "mailbox full",
    None,
    recipient.clone(),
  ));
  writeln!(out, "[all-dead-letter-listener] {}", all_observer.receive_message())?;

  // Trigger a SuppressedDeadLetter event on EventStream
  kit.system().classic().event_stream().publish(SuppressedDeadLetter::new(
    DemoMessage::new("heartbeat-1"),
    sender,
    recipient,
  ));
  writeln!(out, "[all-dead-letter-listener] {}", all_observer.receive_message())?;

  // Trigger a typed UnhandledMessage from a real typed actor
  unhandled_target.tell(DemoMessage::new("ignored-1"));
  writeln!(out, "[all-dead-letter-listener] {}", all_observer.receive_message())?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
