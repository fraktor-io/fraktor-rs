// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The message in the event with which the test kit verifies the subscription
//! of an event stream probe.
//!
//! Pekko's `dummyMessage` is a `DeadLetterSuppression`
//! (`ActorTestKit.scala:180`) in all three events (`:293`, `:301`, `:309`), so
//! once it ends in the dead letters it is a `SuppressedDeadLetter`
//! (`ActorRef.scala:688-690`). A probe that is already subscribed also gets
//! the test events of the next one.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dead_letter::{DeadLetter, SuppressedDeadLetter},
  },
  event::EventClass,
  message::Message,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// Sends `message` to the dead letters, and expects them to report it as
/// suppressed.
fn assert_suppressed(kit: &ActorTestKit, message: &Message) {
  let system = kit.system().classic();
  let reported = Arc::new(Mutex::new(Vec::new()));
  let written = Arc::clone(&reported);
  let listener = system.downgrade().function_ref("letters", move |_: Option<&ClassicActorRef>, event: Message| {
    written.lock().expect("reported").push(if event.is::<SuppressedDeadLetter>() { "suppressed" } else { "dead" });
  });
  for class in [EventClass::of::<DeadLetter>(), EventClass::of::<SuppressedDeadLetter>()] {
    assert!(system.event_stream().subscribe(Some(listener.clone()), class), "the system publishes dead letters");
  }
  let dead_letters = system.dead_letters();
  dead_letters.tell(message.clone(), dead_letters.no_sender());
  system.downgrade().run_until_idle();
  // The guard must not live through a failure: the end of the system reports
  // dead letters too.
  let reported = reported.lock().expect("reported").clone();
  assert_eq!(reported, ["suppressed"]);
}

#[test]
fn the_test_message_of_an_unhandled_message_probe_is_a_suppressed_dead_letter() {
  let kit = ActorTestKit::new("UnhandledMessageProbeTestEvent");
  let subscribed = kit.create_unhandled_message_probe();
  drop(kit.create_unhandled_message_probe());
  assert_suppressed(&kit, subscribed.receive_message().classic().message());
}

#[test]
fn the_test_message_of_a_dead_letter_probe_is_a_suppressed_dead_letter() {
  let kit = ActorTestKit::new("DeadLetterProbeTestEvent");
  let subscribed = kit.create_dead_letter_probe();
  drop(kit.create_dead_letter_probe());
  assert_suppressed(&kit, subscribed.receive_message().classic().message());
}

#[test]
fn the_test_message_of_a_dropped_message_probe_is_a_suppressed_dead_letter() {
  let kit = ActorTestKit::new("DroppedMessageProbeTestEvent");
  let subscribed = kit.create_dropped_message_probe();
  drop(kit.create_dropped_message_probe());
  assert_suppressed(&kit, subscribed.receive_message().classic().message());
}
