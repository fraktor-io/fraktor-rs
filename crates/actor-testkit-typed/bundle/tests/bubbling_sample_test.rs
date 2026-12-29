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
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/BubblingSampleTest.java`,
//! with the actors of `BubblingSample.java` next to it.
//!
//! `middle_management` and `boss` do not handle `Terminated`, so the failure of
//! the worker reaches the boss as a [`DeathPactError`] at each step up.

use std::{io, time::Duration};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, DeathPactError, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// `Protocol.Command` (`BubblingSample.java:32-38`).
#[derive(Clone, Debug)]
enum Command {
  Fail(String),
  Hello { text: String, reply_to: ActorRef<String> },
}

impl Command {
  fn hello(text: &str, reply_to: &ActorRef<String>) -> Self {
    Self::Hello { text: text.to_owned(), reply_to: reply_to.clone() }
  }
}

/// `Worker` (`BubblingSample.java:40-66`).
fn worker() -> Behavior<Command> {
  Behaviors::try_receive_message_with_same(|command| match command {
    | Command::Fail(text) => Err(io::Error::other(text).into()),
    | Command::Hello { text, reply_to } => {
      reply_to.tell(text);
      Ok(())
    },
  })
}

/// Passes each message on to `child`, as the `onCommand` of `MiddleManagement`
/// and of `Boss` does.
fn passing_on_to(child: ActorRef<Command>) -> Behavior<Command> {
  Behaviors::receive_mut_message_with_same(child, |child, command| child.tell(command))
}

/// `MiddleManagement` (`BubblingSample.java:68-101`).
fn middle_management() -> Behavior<Command> {
  Behaviors::setup(|context: &mut dyn ActorContext<Command>| {
    context.log().info("Middle management starting up");
    let child = context.spawn(worker(), "child");
    context.watch(&child);
    passing_on_to(child)
  })
}

/// `Boss` (`BubblingSample.java:103-133`).
fn boss() -> Behavior<Command> {
  Behaviors::supervise(Behaviors::setup(|context: &mut dyn ActorContext<Command>| {
    context.log().info("Boss starting up");
    let middle_management = context.spawn(middle_management(), "middle-management");
    context.watch(&middle_management);
    passing_on_to(middle_management)
  }))
  .on_failure::<DeathPactError>(SupervisorStrategy::restart())
}

// `testBubblingSample` (BubblingSampleTest.java:41-57).
#[test]
fn bubbling_sample() {
  let setup = ActorSystemSetup::empty().with_setup(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let kit = ActorTestKit::with_setup("BubblingSampleTest", setup);
  let boss = kit.spawn_named(boss(), "upper-management");
  let reply_probe = kit.create_test_probe::<String>();
  boss.tell(Command::hello("hi 1", reply_probe.actor_ref()));
  reply_probe.expect_message("hi 1".to_owned());
  boss.tell(Command::Fail("ping".to_owned()));

  // message may be lost when MiddleManagement is stopped, but eventually it
  // will be functional again
  reply_probe.await_assert_default(|| {
    boss.tell(Command::hello("hi 2", reply_probe.actor_ref()));
    reply_probe.expect_message_within(Duration::from_millis(200), "hi 2".to_owned());
  });
}
