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

//! Boss, middle manager, and worker actors of the typed supervision bubbling example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/FaultToleranceDocSpec.scala`
//! (`#bubbling-example`).

mod command;

use std::io;

pub use command::Command;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, DeathPactException, SupervisorStrategy},
};

/// Answers [`Command::Hello`] and fails on [`Command::Fail`].
#[must_use]
pub fn worker() -> Behavior<Command> {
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

/// Spawns and watches a [`worker`] and forwards every command to it.
///
/// It does not handle `Terminated`, so the worker stopping fails it with [`DeathPactException`].
#[must_use]
pub fn middle_management() -> Behavior<Command> {
  Behaviors::setup(|ctx| {
    let child = ctx.spawn(worker(), "worker");
    ctx.watch(&child);
    forwarding_to(child)
  })
}

/// Spawns and watches a [`middle_management`] actor, tells `started` each time it starts, and
/// restarts on [`DeathPactException`].
#[must_use]
pub fn boss(started: ActorRef<()>) -> Behavior<Command> {
  Behaviors::supervise(Behaviors::setup(move |ctx| {
    let middle = ctx.spawn(middle_management(), "middle-management");
    ctx.watch(&middle);
    started.tell(());
    forwarding_to(middle)
  }))
  .on_failure::<DeathPactException>(SupervisorStrategy::restart())
}
