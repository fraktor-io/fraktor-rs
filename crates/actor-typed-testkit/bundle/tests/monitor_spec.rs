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

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/MonitorSpec.scala`.

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const SYSTEM_NAME: &str = "MonitorSpec";

// MonitorSpec.scala L28-37: "monitor messages"
#[test]
fn monitor_messages() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<String>();

  let beh: Behavior<String> =
    Behaviors::monitor(probe.actor_ref().clone(), Behaviors::receive_message(|_| Behaviors::same()));
  let actor_ref: ActorRef<String> = kit.spawn(beh);

  actor_ref.tell(String::from("message"));

  probe.expect_message(String::from("message"));
}

// MonitorSpec.scala L39-53: "monitor messages once per ref initially"
#[test]
fn monitor_messages_once_per_ref_initially() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<String>();
  let monitor = |beh: Behavior<String>| Behaviors::monitor(probe.actor_ref().clone(), beh);

  let beh: Behavior<String> = monitor(monitor(Behaviors::receive_message(|_| Behaviors::same())));
  let actor_ref: ActorRef<String> = kit.spawn(beh);

  actor_ref.tell(String::from("message 1"));
  probe.expect_message(String::from("message 1"));
  actor_ref.tell(String::from("message 2"));
  probe.expect_message(String::from("message 2"));
}

// MonitorSpec.scala L55-71: "monitor messages once per ref recursively"
#[test]
fn monitor_messages_once_per_ref_recursively() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<String>();

  fn next(monitor_ref: ActorRef<String>) -> Behavior<String> {
    let next_ref = monitor_ref.clone();
    Behaviors::monitor(monitor_ref, Behaviors::receive_message(move |_| next(next_ref.clone())))
  }

  let actor_ref: ActorRef<String> = kit.spawn(next(probe.actor_ref().clone()));

  actor_ref.tell(String::from("message 1"));
  probe.expect_message(String::from("message 1"));
  actor_ref.tell(String::from("message 2"));
  probe.expect_message(String::from("message 2"));
  actor_ref.tell(String::from("message 3"));
  probe.expect_message(String::from("message 3"));
}
