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

//! Ported from Pekko's `ReceivePartialSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ReceivePartialSpec.scala`).
//!
//! A Scala partial function is a function that returns `None` where the
//! original's is not defined.

use fraktor_actor_typed::behavior::Behaviors;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Clone, Debug, PartialEq)]
enum Command {
  Command1,
  Command2,
}

#[test]
fn an_immutable_partial_must_correctly_install_the_receive_message_handler() {
  let kit = ActorTestKit::new("ReceivePartialSpec");
  let probe = kit.create_test_probe_named::<Command>("probe");
  let reply = probe.actor_ref().clone();
  let behavior = Behaviors::receive_message_partial(move |command: Command| {
    (command == Command::Command2).then(|| {
      reply.tell(Command::Command2);
      Behaviors::same()
    })
  });
  let actor = kit.spawn(behavior);

  actor.tell(Command::Command1);
  probe.expect_no_message();

  actor.tell(Command::Command2);
  probe.expect_message(Command::Command2);
}

#[test]
fn an_immutable_partial_must_correctly_install_the_receive_handler() {
  let kit = ActorTestKit::new("ReceivePartialSpec");
  let probe = kit.create_test_probe_named::<Command>("probe");
  let reply = probe.actor_ref().clone();
  let behavior = Behaviors::receive_partial(move |_, command: Command| {
    (command == Command::Command2).then(|| {
      reply.tell(Command::Command2);
      Behaviors::same()
    })
  });
  let actor = kit.spawn(behavior);

  actor.tell(Command::Command1);
  probe.expect_no_message();

  actor.tell(Command::Command2);
  probe.expect_message(Command::Command2);
}
