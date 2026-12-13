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

//! Let a worker failure bubble up through two managers using `watch`.
//! Leaving `Terminated` unhandled raises `DeathPactException`, which the boss supervises.
//!
//! Based on Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/FaultToleranceDocSpec.scala`
//! (`#bubbling-example`).
//!
//! Run with `cargo run -p fraktor-examples --example typed_supervision_bubbling`.

use std::io::{self, Write};

use fraktor_actor_kernel::kernel::actor::{logging::LogLevel, setup::ActorSystemSetup, LoggingSettings};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, DeathPactException, SupervisorStrategy},
};
use fraktor_examples::run_example;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

enum Command {
  Fail,
  Hello { message: &'static str, reply_to: ActorRef<&'static str> },
}

fn worker() -> Behavior<Command> {
  Behaviors::try_receive_message(|command| match command {
    | Command::Fail => Err(io::Error::other("worker failed").into()),
    | Command::Hello { message, reply_to } => {
      reply_to.tell(message);
      Ok(Behaviors::same())
    },
  })
}

fn forwarding_to(child: ActorRef<Command>) -> Behavior<Command> {
  Behaviors::receive_message(move |command| {
    child.tell(command);
    Behaviors::same()
  })
}

fn middle_management() -> Behavior<Command> {
  Behaviors::setup(|ctx| {
    let child = ctx.spawn(worker(), "worker");
    ctx.watch(&child);
    forwarding_to(child)
  })
}

fn boss(started: ActorRef<()>) -> Behavior<Command> {
  Behaviors::supervise(Behaviors::setup(move |ctx| {
    let middle = ctx.spawn(middle_management(), "middle-management");
    ctx.watch(&middle);
    started.tell(());
    forwarding_to(middle)
  }))
  .on_failure::<DeathPactException>(SupervisorStrategy::restart())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-supervision-bubbling", setup);
  let started = kit.create_test_probe::<()>();
  let replies = kit.create_test_probe::<&'static str>();
  let boss = kit.spawn_named(boss(started.actor_ref().clone()), "boss");
  started.expect_message(());

  boss.tell(Command::Hello { message: "hello before", reply_to: replies.actor_ref().clone() });
  writeln!(out, "before failure: {}", replies.receive_message())?;
  boss.tell(Command::Fail);
  started.expect_message(());
  writeln!(out, "failure: boss restarted")?;
  boss.tell(Command::Hello { message: "hello after", reply_to: replies.actor_ref().clone() });
  writeln!(out, "after restart: {}", replies.receive_message())?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
