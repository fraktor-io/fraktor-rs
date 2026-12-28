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

//! A test-local stand-in for `SpawnProtocol`, which the port does not have
//! yet.
//!
//! Like `SpawnProtocol.Spawn(behavior, name, props, replyTo)`, a [`Spawn`]
//! asks the actor running [`Spawn::spawner`] to spawn a child with `props`
//! and answer its reference.

use std::fmt;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  props::Props,
};

type Work = Box<dyn FnOnce(&mut dyn ActorContext<Spawn>) + Send>;

/// `SpawnProtocol.Spawn`, carrying the spawn as work for the spawner.
pub(crate) struct Spawn {
  work: Work,
}

impl Spawn {
  /// `SpawnProtocol.Spawn(behavior, name, props, replyTo)`.
  pub(crate) fn new<T: Send + 'static>(
    behavior: Behavior<T>,
    name: &str,
    props: impl Into<Props>,
    reply_to: ActorRef<ActorRef<T>>,
  ) -> Self {
    let name = name.to_owned();
    let props = props.into();
    let work = move |context: &mut dyn ActorContext<Spawn>| {
      reply_to.tell(context.spawn_with_props(behavior, &name, props));
    };
    Self { work: Box::new(work) }
  }

  /// `SpawnProtocol()`: spawns the child each [`Spawn`] asks for.
  pub(crate) fn spawner() -> Behavior<Spawn> {
    Behaviors::receive(|context, spawn: Spawn| {
      (spawn.work)(context);
      Behaviors::same()
    })
  }
}

impl fmt::Debug for Spawn {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("Spawn")
  }
}
