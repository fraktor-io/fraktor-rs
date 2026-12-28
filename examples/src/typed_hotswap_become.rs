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

//! Typed counterparts of the classic `HotSwapActor` and `Swapper`.
//!
//! Every function returns a [`Behavior`], and an actor changes state by returning the next one.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#hot-swap-actor`, `#swapper`)
//! - `docs/src/main/paradox/typed/from-classic.md` (`become`)

mod mood_command;
mod swap;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

pub use mood_command::MoodCommand;
pub use swap::Swap;

/// Starts without a mood. The first command chooses one and gets no reply.
#[must_use]
pub fn hot_swap() -> Behavior<MoodCommand> {
  Behaviors::receive_message(|command| match command {
    | MoodCommand::Foo { .. } => angry(),
    | MoodCommand::Bar { .. } => happy(),
  })
}

fn angry() -> Behavior<MoodCommand> {
  Behaviors::receive_message(|command| match command {
    | MoodCommand::Foo { reply_to } => {
      reply_to.tell("I am already angry?");
      Behaviors::same()
    },
    | MoodCommand::Bar { .. } => happy(),
  })
}

fn happy() -> Behavior<MoodCommand> {
  Behaviors::receive_message(|command| match command {
    | MoodCommand::Bar { reply_to } => {
      reply_to.tell("I am already happy :-)");
      Behaviors::same()
    },
    | MoodCommand::Foo { .. } => angry(),
  })
}

/// Reports `Hi` and `Ho` to `log` in turn.
///
/// The classic `Swapper` pushes a behavior and pops it again. Typed has no behavior stack, so the
/// behavior that says `Ho` keeps the previous behavior and returns it.
#[must_use]
pub fn swapper(log: ActorRef<&'static str>) -> Behavior<Swap> {
  Behaviors::receive_message(move |Swap| {
    log.tell("Hi");
    swapped(log.clone(), swapper(log.clone()))
  })
}

fn swapped(log: ActorRef<&'static str>, previous: Behavior<Swap>) -> Behavior<Swap> {
  Behaviors::receive_message(move |Swap| {
    log.tell("Ho");
    previous.clone()
  })
}
