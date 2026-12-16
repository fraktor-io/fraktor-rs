// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/SpawnProtocolDocSpec.scala`
//! (1 case).

use std::{sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  props::Props,
  spawn_protocol::{SpawnCommand, SpawnProtocol},
};
use fraktor_testkit_typed::{test_probe::TestProbe, TestKitSettings};

#[derive(Clone, Debug)]
struct Greet {
  whom: String,
  reply_to: ActorRef<Greeted>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Greeted {
  whom: String,
  from: ActorRef<Greet>,
}

fn hello_world() -> Behavior<Greet> {
  Behaviors::receive(|ctx, msg: Greet| {
    msg.reply_to.tell(Greeted { whom: msg.whom, from: ctx.self_ref() });
    Behaviors::same()
  })
}

fn hello_world_main() -> Behavior<SpawnCommand> {
  Behaviors::setup(|_ctx| SpawnProtocol::behavior())
}

// SpawnProtocolDocSpec.scala L60-87:
// "ActorSystem with SpawnProtocol" must "be able to spawn actors"
#[test]
fn actor_system_with_spawn_protocol_must_be_able_to_spawn_actors() {
  let settings = TestKitSettings::new();
  let ask_timeout = settings.dilated(Duration::from_secs(3));
  let system = ActorSystem::new(hello_world_main(), "hello", Arc::new(ChannelBoundary::new()));
  let guardian = system.guardian().clone();
  let done_probe = TestProbe::<Greeted>::with_settings(&system, "doneProbe", settings);
  let done_ref = done_probe.actor_ref().clone();

  enum DriverMsg {
    GreeterReady(ActorRef<Greet>),
    ReplyToReady(ActorRef<Greeted>),
  }

  fn awaiting(greeter: Option<ActorRef<Greet>>, reply_to: Option<ActorRef<Greeted>>) -> Behavior<DriverMsg> {
    Behaviors::receive_message(move |msg: DriverMsg| {
      let (next_greeter, next_reply_to) = match msg {
        | DriverMsg::GreeterReady(actor) => (Some(actor), reply_to.clone()),
        | DriverMsg::ReplyToReady(actor) => (greeter.clone(), Some(actor)),
      };
      if let (Some(g), Some(r)) = (next_greeter.as_ref(), next_reply_to.as_ref()) {
        g.tell(Greet { whom: String::from("Pekko"), reply_to: r.clone() });
        return Behaviors::stopped();
      }
      awaiting(next_greeter, next_reply_to)
    })
  }

  let driver_reply = TestProbe::<ActorRef<DriverMsg>>::with_settings(&system, "driverReply", settings);
  let driver_behavior = Behaviors::setup(move |ctx| {
    ctx.ask(
      &guardian,
      ask_timeout,
      |reply_to| SpawnProtocol::spawn(hello_world(), "greeter", Props::empty(), reply_to),
      |res| DriverMsg::GreeterReady(res.expect("spawn greeter must succeed")),
    );
    let done_for_greeted = done_ref.clone();
    let greeted_behavior = Behaviors::receive_message(move |msg: Greeted| {
      done_for_greeted.tell(msg);
      Behaviors::stopped()
    });
    ctx.ask(
      &guardian,
      ask_timeout,
      move |reply_to| SpawnProtocol::spawn(greeted_behavior, "", Props::empty(), reply_to),
      |res| DriverMsg::ReplyToReady(res.expect("spawn anonymous greeted receiver must succeed")),
    );

    awaiting(None, None)
  });

  system.tell(SpawnProtocol::spawn(driver_behavior, "driver", Props::empty(), driver_reply.actor_ref().clone()));
  system.classic().downgrade().run_until_idle();
  let _driver = driver_reply.receive_message();

  let greeted = done_probe.receive_message();
  assert_eq!(greeted.whom, "Pekko");
  assert_eq!(greeted.from.path().name(), "greeter");

  system.terminate();
  system.classic().downgrade().run_until_idle();
  assert!(
    matches!(system.when_terminated().result(), Some(Ok(_))),
    "SpawnProtocolDocSpec system must terminate cleanly"
  );
}
