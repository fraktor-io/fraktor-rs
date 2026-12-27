// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A message protocol for actors that spawn child actors on demand.
//!
//! Mirrors `org.apache.pekko.actor.typed.SpawnProtocol`.

mod spawn_command;

pub use spawn_command::SpawnCommand;

use alloc::{format, string::String};

use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  props::Props,
};

/// A message protocol for actors that support spawning a child actor when
/// receiving a [`SpawnCommand`] and sending back the child's [`ActorRef`].
///
/// Mirrors `org.apache.pekko.actor.typed.SpawnProtocol` (`SpawnProtocol.scala:36-85`).
///
/// Typical usage is as the user guardian of an
/// [`ActorSystem`](crate::actor_system::ActorSystem), optionally wrapped in
/// [`Behaviors::setup`] to start initial actors before delegating to
/// [`SpawnProtocol::behavior`].
pub struct SpawnProtocol;

impl SpawnProtocol {
  /// Returns a behavior that spawns arbitrary children on demand in response
  /// to [`SpawnCommand`] messages.
  ///
  /// Mirrors `SpawnProtocol.apply()` / `SpawnProtocol.create()`.
  #[must_use]
  pub fn behavior() -> Behavior<SpawnCommand> {
    Behaviors::receive(|ctx, msg: SpawnCommand| {
      let (behavior, name, props, reply) = msg.into_parts();
      let child_ref = if name.is_empty() {
        ctx.spawn_child(behavior, None, props)
      } else {
        let unique_name = next_unique_child_name(ctx, &name);
        ctx.spawn_child(behavior, Some(&unique_name), props)
      };
      reply(child_ref);
      Behaviors::same()
    })
  }

  /// Creates a [`SpawnCommand`] instructing a [`SpawnProtocol`] actor to spawn
  /// `behavior` with `name` and `props`, and send the child's [`ActorRef`] to
  /// `reply_to`.
  ///
  /// Mirrors `SpawnProtocol.Spawn(behavior, name, props, replyTo)`.
  #[must_use]
  pub fn spawn<T: Send + 'static>(
    behavior: Behavior<T>,
    name: impl Into<String>,
    props: impl Into<Props>,
    reply_to: ActorRef<ActorRef<T>>,
  ) -> SpawnCommand {
    SpawnCommand::spawn(behavior, name, props, reply_to)
  }
}

fn next_unique_child_name(ctx: &dyn ActorContext<SpawnCommand>, base_name: &str) -> String {
  if ctx.child(base_name).is_none() {
    return String::from(base_name);
  }
  let mut suffix: u64 = 1;
  loop {
    let candidate = format!("{base_name}-{suffix}");
    if ctx.child(&candidate).is_none() {
      return candidate;
    }
    suffix += 1;
  }
}
