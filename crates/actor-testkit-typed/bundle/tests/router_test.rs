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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/RouterTest.java`.
//!
//! The file has one `@Test`. `showPoolRouting` and `showGroupRouting` are
//! snippets of the documentation that only its `main` starts, and no test
//! runs them, so they are not here.
//!
//! The case relies on the ring placing the ids `123` and `abcdef` on different
//! routees. The ring hashes the routees' full paths, URL scheme included, so
//! the system of the test kit uses `pekko://` in place of the default
//! `fraktor://` (#2109) and the ids stay those of the original.

use std::num::NonZeroU32;

use fraktor_actor_kernel::kernel::actor::setup::{ActorProtocol, ActorSystemSetup, BootstrapSetup};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  receptionist::{Receptionist, Registered, ServiceKey},
  routing::Routers,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// `Proxy.Message` (`RouterTest.java:88-105`).
#[derive(Clone, Debug, PartialEq, Eq)]
struct Message {
  id: String,
  content: String,
}

impl Message {
  fn new(id: &str, content: &str) -> Self {
    Self { id: id.to_owned(), content: content.to_owned() }
  }
}

/// `Proxy.create` (`RouterTest.java:107-116`).
fn proxy(monitor: ActorRef<String>) -> Behavior<Message> {
  Behaviors::receive_message(move |message: Message| {
    monitor.tell(message.id);
    Behaviors::same()
  })
}

// `showGroupRoutingWithConsistentHashing` (RouterTest.java:203-253).
#[test]
fn show_group_routing_with_consistent_hashing() {
  let setup = ActorSystemSetup::empty().with_setup(BootstrapSetup::new().with_protocol(ActorProtocol::Pekko));
  let kit = ActorTestKit::with_setup("RouterTest", setup);
  let probe1 = kit.create_test_probe::<String>();
  let probe2 = kit.create_test_probe::<String>();
  let registering_key = ServiceKey::<Message>::new("aggregator-key");

  let proxy1 = kit.spawn(proxy(probe1.actor_ref().clone()));
  let proxy2 = kit.spawn(proxy(probe2.actor_ref().clone()));

  let waiter_probe = kit.create_test_probe::<Registered>();
  for proxy in [proxy1, proxy2] {
    let register = Receptionist::register_with_reply(&registering_key, proxy, waiter_probe.actor_ref().clone());
    kit.system().receptionist().tell(register);
  }
  // wait until both registrations get Receptionist.Registered
  waiter_probe.receive_messages(2);

  // messages sent to a router with consistent hashing
  let virtual_nodes_factor = NonZeroU32::new(10).expect("10 is positive");
  let router = kit.spawn(
    Routers::group(registering_key)
      .with_consistent_hashing_routing(virtual_nodes_factor, |message: &Message| message.id.clone())
      .into(),
  );

  let id1 = "123";
  router.tell(Message::new(id1, "Text1"));
  router.tell(Message::new(id1, "Text2"));

  let id2 = "abcdef";
  router.tell(Message::new(id2, "Text3"));
  router.tell(Message::new(id2, "Text4"));

  // Then messages with an equal id reach the same actor, so the first message
  // of each probe is equal to its second.
  probe1.expect_message(probe1.receive_message());
  probe2.expect_message(probe2.receive_message());
}
