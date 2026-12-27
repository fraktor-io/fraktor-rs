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
use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;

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
  ///
  /// # Errors
  ///
  /// Only the first conversion of a system creates the adapter, and calls one
  /// after the other do not fail. A context that calls this while another one
  /// is still creating the adapter waits up to the system's
  /// `creation-timeout`, and gets an [`ExtensionError`] where Pekko throws. On
  /// an execution host that cannot block its callers it gets the error at
  /// once. There, select
  /// [`Receptionist::preparation`](crate::receptionist::Receptionist::preparation)
  /// in the setup of the system, which creates the adapter at its start, or
  /// convert the system once before you share it.
  fn to_typed(&self) -> Result<Arc<ActorSystem<Infallible>>, ExtensionError>;

  /// Spawns `behavior` as a child of the user guardian, under a name the
  /// system generates.
  ///
  /// Mirrors `ClassicActorSystemOps.spawnAnonymous(behavior, props)`.
  ///
  /// # Panics
  ///
  /// Panics once the system has terminated or when the system refuses `props`,
  /// as Pekko throws. Use [`spawn`](Self::spawn) to get an error instead. A
  /// typed adapter that could not be created does not fail this call, see
  /// [`spawn`](Self::spawn).
  /// Also panics if [`PropsAdapter::props`] cannot supervise the behavior.
  /// Construct mutable instances inside `Behaviors::setup`.
  fn spawn_anonymous<T: Clone + Send + Sync + 'static>(&mut self, behavior: Behavior<T>, props: &Props) -> ActorRef<T>;

  /// Spawns `behavior` as a child of the user guardian named `name`.
  ///
  /// Mirrors `ClassicActorSystemOps.spawn(behavior, name, props)`.
  ///
  /// The actor starts even when the typed adapter of the system could not be
  /// created. Pekko does not touch the adapter here
  /// (`ActorRefFactoryAdapter.scala:45-65`): the context of the actor looks it
  /// up when the actor asks for its system (`ActorContextAdapter.scala:65`), so
  /// the failure shows there. In fraktor
  /// [`as_typed_system`](crate::actor_system::ActorSystemView::as_typed_system)
  /// then returns `None`, and [`to_typed`](Self::to_typed) returns the failure.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the system refuses the actor, as
  /// Pekko throws: the name is invalid or taken, the system is stopping, or
  /// `props` are not configured.
  ///
  /// # Panics
  ///
  /// Panics if [`PropsAdapter::props`] cannot supervise the behavior, including a
  /// mutable instance supplied directly. Construct it inside `Behaviors::setup`.
  fn spawn<T: Clone + Send + Sync + 'static>(
    &mut self,
    behavior: Behavior<T>,
    name: &str,
    props: &Props,
  ) -> Result<ActorRef<T>, ActorCreationError>;
}

impl ClassicActorSystemOps for ClassicActorSystem {
  fn to_typed(&self) -> Result<Arc<ActorSystem<Infallible>>, ExtensionError> {
    let adapter = self.cached_adapter(ActorSystem::from_classic)?;
    if let Ok(registry) = TypedExtensionRegistry::try_for_weak(&self.downgrade()) {
      registry.bind_typed_system(&adapter);
    }
    Ok(adapter)
  }

  fn spawn_anonymous<T: Clone + Send + Sync + 'static>(&mut self, behavior: Behavior<T>, props: &Props) -> ActorRef<T> {
    // The context of the actor finds the typed system only after a conversion.
    // A failure is kept, and shows where the actor asks for that system.
    drop(self.to_typed());
    let child = self.actor_of(PropsAdapter::props(behavior, props));
    ActorRef::new(Arc::new(ClassicRef::new(child)))
  }

  fn spawn<T: Clone + Send + Sync + 'static>(
    &mut self,
    behavior: Behavior<T>,
    name: &str,
    props: &Props,
  ) -> Result<ActorRef<T>, ActorCreationError> {
    // As in `spawn_anonymous`.
    drop(self.to_typed());
    let child = self.try_actor_of(PropsAdapter::props(behavior, props), Some(name))?;
    Ok(ActorRef::new(Arc::new(ClassicRef::new(child))))
  }
}
