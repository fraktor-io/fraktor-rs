// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The operations a classic actor system gains from the adapter.

use alloc::sync::Arc;
use core::convert::Infallible;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem as ClassicActorSystem;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;

use crate::{
  actor_ref::ActorRef, actor_system::ActorSystem, adapter::PropsAdapter, behavior::Behavior,
  extension::TypedExtensionRegistry, internal::adapter::classic::ClassicRef, props::Props,
};

/// Adapts a classic actor system and spawns typed actors in it.
///
/// Mirrors `ClassicActorSystemOps` of Pekko's adapter package
/// (`package.scala:48-82`). A typed actor started this way is a child of
/// the user guardian, its behavior stops on any failure, as
/// `Behaviors.supervise(behavior).onFailure(SupervisorStrategy.stop)` makes
/// it, and it takes a message of type `T` that a classic actor sends it as
/// it is, which is why `T` must be `Clone + Sync` (see
/// [`PropsAdapter::props`]).
pub trait ClassicActorSystemOps {
  /// Returns the same typed actor system on every call for this classic system.
  ///
  /// Mirrors `ClassicActorSystemOps.toTyped` and Pekko's `ActorSystem[Nothing]`.
  /// The adapter shares the classic system's lifecycle. Dropping the classic
  /// owner terminates the system, and calling [`ActorSystem::terminate`] on
  /// the adapter requests termination of that same system.
  fn to_typed(&self) -> Arc<ActorSystem<Infallible>>;

  /// Spawns `behavior` as a child of the user guardian, under a name the
  /// system generates.
  ///
  /// Mirrors `ClassicActorSystemOps.spawnAnonymous(behavior, props)`.
  ///
  /// # Panics
  ///
  /// Panics once the system has terminated, or when the system refuses
  /// `props`, as Pekko throws.
  fn spawn_anonymous<T: Clone + Send + Sync + 'static>(&mut self, behavior: Behavior<T>, props: &Props) -> ActorRef<T>;

  /// Spawns `behavior` as a child of the user guardian named `name`.
  ///
  /// Mirrors `ClassicActorSystemOps.spawn(behavior, name, props)`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the system refuses the actor, as
  /// Pekko throws: the name is invalid or taken, the system is stopping, or
  /// `props` are not configured.
  fn spawn<T: Clone + Send + Sync + 'static>(
    &mut self,
    behavior: Behavior<T>,
    name: &str,
    props: &Props,
  ) -> Result<ActorRef<T>, ActorCreationError>;
}

impl ClassicActorSystemOps for ClassicActorSystem {
  fn to_typed(&self) -> Arc<ActorSystem<Infallible>> {
    let adapter = self.cached_adapter(ActorSystem::from_classic);
    if let Ok(registry) = TypedExtensionRegistry::try_for_weak(&self.downgrade()) {
      registry.bind_typed_system(&adapter);
    }
    adapter
  }

  fn spawn_anonymous<T: Clone + Send + Sync + 'static>(&mut self, behavior: Behavior<T>, props: &Props) -> ActorRef<T> {
    drop(self.to_typed());
    let child = self.actor_of(PropsAdapter::props(behavior, props));
    let no_sender = child.no_sender();
    ActorRef::new(Arc::new(ClassicRef::new(child, no_sender)))
  }

  fn spawn<T: Clone + Send + Sync + 'static>(
    &mut self,
    behavior: Behavior<T>,
    name: &str,
    props: &Props,
  ) -> Result<ActorRef<T>, ActorCreationError> {
    drop(self.to_typed());
    let child = self.try_actor_of(PropsAdapter::props(behavior, props), Some(name))?;
    let no_sender = child.no_sender();
    Ok(ActorRef::new(Arc::new(ClassicRef::new(child, no_sender))))
  }
}
