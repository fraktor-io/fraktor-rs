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
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/FaultToleranceDocSpec.scala`
//! (1 case).
//!
//! The original's `pekko.loglevel = off` is the `LoggingSettings` of the test
//! kit, and its `RuntimeException` is a `TestError`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::{
  actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup, supervision::ActorError,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, DeathPactError, SupervisorStrategy},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestError};

/// `Protocol.Command` (`FaultToleranceDocSpec.scala:32-36`).
enum Command {
  Fail(&'static str),
  Hello { text: &'static str, reply_to: ActorRef<&'static str> },
}

/// `Worker` (`FaultToleranceDocSpec.scala:39-48`).
fn worker() -> Behavior<Command> {
  Behaviors::try_receive_message(|command| match command {
    | Command::Fail(text) => Err(ActorError::from(TestError::new(text))),
    | Command::Hello { text, reply_to } => {
      reply_to.tell(text);
      Ok(Behaviors::same())
    },
  })
}

/// `MiddleManagement` (`FaultToleranceDocSpec.scala:50-68`).
fn middle_management() -> Behavior<Command> {
  Behaviors::setup(|context| {
    context.log().info("Middle management starting up");
    // default supervision of child, meaning that it will stop on failure
    let child = context.spawn(worker(), "child");
    // we want to know when the child terminates, but since we do not handle
    // the Terminated signal, we will in turn fail on child termination
    context.watch(&child);

    Behaviors::receive_message_with_same(move |message| child.tell(message))
  })
}

/// `Boss` (`FaultToleranceDocSpec.scala:70-88`).
fn boss() -> Behavior<Command> {
  Behaviors::supervise(Behaviors::setup(|context| {
    context.log().info("Boss starting up");
    // default supervision of child, meaning that it will stop on failure
    let middle_management = context.spawn(middle_management(), "middle-management");
    context.watch(&middle_management);

    // when middle management fails with a DeathPactError this actor also fails
    Behaviors::receive_message_with_same(move |message| middle_management.tell(message))
  }))
  .on_failure::<DeathPactError>(SupervisorStrategy::restart())
}

// "Bubbling of failures" must "have an example for the docs"
// (FaultToleranceDocSpec.scala:101-114).
#[test]
fn bubbling_of_failures_must_have_an_example_for_the_docs() {
  let setup = ActorSystemSetup::empty().with_setup(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let kit = ActorTestKit::with_setup("FaultToleranceDocSpec", setup);
  let boss = kit.spawn_named(boss(), "upper-management");
  let reply_probe = kit.create_test_probe::<&'static str>();
  boss.tell(Command::Hello { text: "hi 1", reply_to: reply_probe.actor_ref().clone() });
  reply_probe.expect_message("hi 1");
  boss.tell(Command::Fail("ping"));

  // message may be lost when MiddleManagement is stopped, but eventually it will be functional again
  reply_probe.await_assert_within(Duration::from_secs(5), || {
    boss.tell(Command::Hello { text: "hi 2", reply_to: reply_probe.actor_ref().clone() });
    reply_probe.expect_message_within(Duration::from_millis(200), "hi 2");
  });
}
