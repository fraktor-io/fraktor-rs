// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/SpawnProtocolDocTest.java`.
//!
//! Upstream only compiles its `main`. The port runs it, with a wait for the
//! greeting where upstream sleeps for 3 seconds. As upstream, it asks from
//! outside the system, unlike `SpawnProtocolDocSpec`, which asks from an actor.

mod support {
  mod hello_world;

  pub(crate) use hello_world::{hello_world, Greet, Greeted};
}

use std::{sync::Arc, time::Duration};

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  pattern::AskPattern,
  props::Props,
  spawn_protocol::{SpawnCommand, SpawnProtocol},
};
use fraktor_testkit_typed::{logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestKitSettings};

use support::{hello_world, Greet, Greeted};

/// `HelloWorldMain` (`SpawnProtocolDocTest.java:39-51`).
fn hello_world_main() -> Behavior<SpawnCommand> {
  Behaviors::setup(|_| {
    // Start initial tasks
    // context.spawn(...)

    SpawnProtocol::behavior()
  })
}

// `main` (SpawnProtocolDocTest.java:55-99).
#[test]
fn actors_spawned_by_ask_greet_each_other() {
  let settings = TestKitSettings::new();
  let system = ActorSystem::new(hello_world_main(), "hello", Arc::new(ChannelBoundary::new()));
  attach_wait_driver(system.classic());
  let timeout = settings.dilated(Duration::from_secs(3));
  let scheduler = system.scheduler();

  let greeter = AskPattern::ask(system.guardian(), timeout, &*scheduler, |reply_to| {
    SpawnProtocol::spawn(hello_world(), "greeter", Props::empty(), reply_to)
  });

  let greeted_behavior = Behaviors::receive(|context, Greeted { whom, from }| {
    context.log().info(&format!("Greeting for {whom} from {from:?}"));
    Behaviors::stopped()
  });
  let greeted_reply_to = AskPattern::ask(system.guardian(), timeout, &*scheduler, |reply_to| {
    SpawnProtocol::spawn(greeted_behavior, "", Props::empty(), reply_to)
  });

  let greeter: ActorRef<Greet> = greeter.await_result(timeout);
  let greeted_reply_to: ActorRef<Greeted> = greeted_reply_to.await_result(timeout);
  assert_eq!(greeter.path().elements(), ["user", "greeter"]);
  assert_eq!(greeted_reply_to.path().parent(), *system.path());
  assert!(greeted_reply_to.path().name().starts_with('$'), "an empty name spawns an anonymous actor");

  LoggingTestKit::info("Hello Pekko!").expect(&system, || {
    LoggingTestKit::info(format!("Greeting for Pekko from {greeter:?}")).expect(&system, || {
      greeter.tell(Greet { whom: "Pekko".to_owned(), reply_to: greeted_reply_to.clone() });
    });
  });
  TestProbe::<()>::new(&system).expect_terminated(&greeted_reply_to);
  system.terminate().await_result(settings.default_actor_system_shutdown_timeout());
}
