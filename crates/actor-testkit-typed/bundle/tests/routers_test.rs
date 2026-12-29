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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/javadsl/RoutersTest.java`.
//!
//! `compileOnlyApiTest` (`RoutersTest.java:41-48`) has no `@Test`: the original
//! only compiles it, and so does the port.

use std::sync::Arc;

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  receptionist::ServiceKey,
  routing::Routers,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const _: fn() -> [Behavior<String>; 2] = compile_only_api_test;

fn compile_only_api_test() -> [Behavior<String>; 2] {
  let key = ServiceKey::<String>::new("key");
  let group = Routers::group(key).with_random_routing().with_round_robin_routing();
  let pool = Routers::pool(5, Behaviors::empty::<String>()).with_random_routing().with_round_robin_routing();
  [group.into(), pool.into()]
}

// `poolBroadcastTest` (RoutersTest.java:50-77). The original counts the
// broadcast messages by reference (`msg == broadcastMsg`), so the messages are
// `Arc<str>`, compared by pointer.
#[test]
fn pool_broadcast_test() {
  let kit = ActorTestKit::new("RoutersTest");
  let probe = kit.create_test_probe::<Arc<str>>();
  let probe_ref = probe.actor_ref().clone();
  let behavior = Behaviors::receive_message(move |message: Arc<str>| {
    probe_ref.tell(message);
    Behaviors::same()
  });
  let pool =
    kit.spawn(Routers::pool(4, behavior).with_broadcast_predicate(|message| message.starts_with("bc-")).into());

  let not_broadcast_message: Arc<str> = Arc::from("not-bc-message");
  pool.tell(Arc::clone(&not_broadcast_message));

  let broadcast_message: Arc<str> = Arc::from("bc-message");
  pool.tell(Arc::clone(&broadcast_message));

  let messages = probe.receive_messages(5);
  assert!(messages.contains(&not_broadcast_message), "non-broadcast message arrives");
  let broadcast = messages.iter().filter(|message| Arc::ptr_eq(message, &broadcast_message)).count();
  assert_eq!(broadcast, 4, "broadcast message arrives 4 times");
}
