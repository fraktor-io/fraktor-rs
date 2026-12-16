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

//! Command message accepted by a [`SpawnProtocol`](crate::spawn_protocol::SpawnProtocol) actor.

use alloc::{boxed::Box, string::String, sync::Arc};
use core::{any::Any, convert::Infallible, fmt};

use crate::{actor_ref::ActorRef, behavior::Behavior, context::ChildBehavior, props::Props};

type SpawnReply = Arc<dyn Fn(ActorRef<Box<dyn Any + Send>>) + Send + Sync>;

/// A command instructing a [`SpawnProtocol`](crate::spawn_protocol::SpawnProtocol)
/// actor to spawn a child actor and send its [`ActorRef`] to a reply target.
///
/// Mirrors `org.apache.pekko.actor.typed.SpawnProtocol.Command` and
/// `org.apache.pekko.actor.typed.SpawnProtocol.Spawn`.
#[derive(Clone)]
pub struct SpawnCommand {
  behavior: ChildBehavior,
  name: String,
  props: Props,
  reply_to: ActorRef<Infallible>,
  reply: SpawnReply,
}

impl SpawnCommand {
  /// Creates a spawn command for `behavior` under `name` with `props`,
  /// sending the spawned child's [`ActorRef`] to `reply_to`.
  ///
  /// When `name` is empty, an anonymous child actor is spawned. When `name` is
  /// already taken by a live child, a unique `-1`, `-2`, ... suffix is
  /// appended.
  #[must_use]
  pub fn spawn<T: Send + 'static>(
    behavior: Behavior<T>,
    name: impl Into<String>,
    props: impl Into<Props>,
    reply_to: ActorRef<ActorRef<T>>,
  ) -> Self {
    let reply_target = reply_to.to_nothing();
    let reply: SpawnReply = Arc::new(move |child_ref| {
      reply_to.tell(child_ref.typed_child::<T>());
    });
    Self {
      behavior: ChildBehavior::new(behavior),
      name: name.into(),
      props: props.into(),
      reply_to: reply_target,
      reply,
    }
  }

  /// Returns the type-erased child behavior to spawn.
  #[must_use]
  pub fn behavior(&self) -> &ChildBehavior {
    &self.behavior
  }

  /// Returns the requested child name, or `""` for an anonymous child.
  #[must_use]
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the [`Props`] to apply when spawning the child.
  #[must_use]
  pub fn props(&self) -> &Props {
    &self.props
  }

  pub(crate) fn into_parts(self) -> (ChildBehavior, String, Props, SpawnReply) {
    (self.behavior, self.name, self.props, self.reply)
  }
}

impl PartialEq for SpawnCommand {
  fn eq(&self, other: &Self) -> bool {
    self.behavior == other.behavior
      && self.name == other.name
      && self.props == other.props
      && self.reply_to == other.reply_to
  }
}

impl Eq for SpawnCommand {}

impl fmt::Debug for SpawnCommand {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("SpawnCommand")
      .field("behavior", &self.behavior)
      .field("name", &self.name)
      .field("props", &self.props)
      .field("reply_to", &self.reply_to)
      .finish()
  }
}
