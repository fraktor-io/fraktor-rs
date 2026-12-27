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

//! The provider of the actor references of a system.

use fraktor_actor_kernel_domain::actor::Address;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_ref_provider::ActorOfRequest;
use crate::kernel::actor::error::ActorCreationError;

#[cfg(test)]
#[path = "provider_trait_test.rs"]
mod tests;

/// Creates the actors of a system and resolves paths to their references.
///
/// Mirrors `org.apache.pekko.actor.ActorRefProvider`
/// (`ActorRefProvider.scala:41-192`). Every system has one, by default the
/// [`LocalActorRefProvider`](crate::kernel::actor::actor_ref_provider::LocalActorRefProvider).
/// Another provider keeps the local one its
/// [`ActorRefProviderFactory`](crate::kernel::actor::actor_ref_provider::ActorRefProviderFactory)
/// receives and hands on to it what concerns this system, as
/// `RemoteActorRefProvider` does with its `local`
/// (`RemoteActorRefProvider.scala:192-198`).
///
/// The system checks the name of an actor, keeps it free of duplicates and
/// refuses it under a parent that stops before it asks the provider
/// (`dungeon/Children.scala:310-316`). It calls a provider with none of its
/// locks held, on the thread of the caller, so a provider may call the system
/// again.
///
/// The provider does not see the guardians, the listener of the dead letters
/// and the function references, which the system starts itself. It sees the head
/// of a pool and the routees the pool adds later, and not the routees that are
/// created together with the head.
pub trait ActorRefProvider: Send + Sync {
  /// Returns the path of the root guardian, which carries no remote address.
  ///
  /// Mirrors `ActorRefProvider.rootPath`.
  fn root_path(&self) -> &ActorPath;

  /// Returns the address other systems reach this system at.
  ///
  /// Mirrors `ActorRefProvider.getDefaultAddress`. Without a transport it is the
  /// address of [`root_path`](Self::root_path).
  fn default_address(&self) -> &Address;

  /// Returns the address a reference of this system carries when it is sent to
  /// `address`, or `None` when this system cannot reach `address`.
  ///
  /// Mirrors `ActorRefProvider.getExternalAddressFor`.
  fn external_address_for(&self, address: &Address) -> Option<Address>;

  /// Creates the actor `request` describes and returns its reference.
  ///
  /// Mirrors `ActorRefProvider.actorOf`. The name is reserved until the actor is
  /// created, and it is free again when `request` is dropped before that. The
  /// local provider puts the actor under its supervisor. The system does not do
  /// that for a reference from elsewhere.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the configuration, the state of the
  /// system or the provider itself refuses the actor. The creator of the actor
  /// gets that error.
  fn actor_of(&self, request: ActorOfRequest<'_>) -> Result<ActorRef, ActorCreationError>;

  /// Resolves `path` to a reference, which is equivalent to the dead letters
  /// when no such actor exists.
  ///
  /// Mirrors `ActorRefProvider.resolveActorRef`.
  fn resolve_actor_ref(&self, path: &ActorPath) -> ActorRef;
}
