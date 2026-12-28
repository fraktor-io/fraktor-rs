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

//! `ActorRef::narrow`, which mirrors Pekko's `ActorRef.narrow[U <: T]`
//! (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorRef.scala:44-47`).

use std::time::Duration;

use fraktor_actor_typed_kernel::{actor_ref::ActorRef, eventstream::EventStream};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Debug, PartialEq)]
enum Wide {
  Text(String),
}

impl From<String> for Wide {
  fn from(text: String) -> Self {
    Self::Text(text)
  }
}

#[test]
fn a_narrowed_reference_names_the_same_actor_and_delivers_converted_messages() {
  let kit = ActorTestKit::new("ActorRefNarrowTest");
  let probe = kit.create_test_probe::<Wide>();
  let wide = probe.actor_ref().clone();
  let narrow = wide.narrow::<String>();

  assert_eq!(narrow, wide, "a narrowed reference is the same actor");
  assert_eq!((narrow.path(), narrow.uid()), (wide.path(), wide.uid()));
  assert_eq!(narrow.classic_ref(), wide.classic_ref());

  narrow.tell(String::from("hello"));
  probe.expect_message(Wide::Text(String::from("hello")));
}

#[test]
fn unsubscribing_the_wide_reference_ends_the_subscription_made_through_a_narrowed_one() {
  let kit = ActorTestKit::new("ActorRefNarrowTest");
  let listener = kit.create_test_probe::<Wide>();
  let barrier = kit.create_test_probe::<String>();
  let stream = kit.system().event_stream();
  stream.tell(EventStream::subscribe(listener.actor_ref().narrow::<String>()));
  stream.tell(EventStream::unsubscribe(listener.actor_ref().clone()));
  stream.tell(EventStream::subscribe(barrier.actor_ref().clone()));
  stream.tell(EventStream::publish(String::from("after unsubscribe")));
  barrier.expect_message(String::from("after unsubscribe"));
  listener.expect_no_message_within(kit.test_kit_settings().dilated(Duration::from_millis(100)));
}

#[test]
fn unsafe_upcast_on_a_narrowed_reference_delivers_messages_without_panicking() {
  let kit = ActorTestKit::new("ActorRefNarrowTest");
  let probe = kit.create_test_probe::<Wide>();
  let wide = probe.actor_ref().clone();
  let narrow = wide.narrow::<String>();
  let upcast: ActorRef<Wide> = narrow.unsafe_upcast();

  upcast.tell(Wide::Text(String::from("via upcast")));
  probe.expect_message(Wide::Text(String::from("via upcast")));
}
