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

//! The provider of the actor references of a system, and what stands around its
//! guardians (`ActorRefProvider.scala`).

mod actor_of_request;
mod actor_ref_provider_factory;
mod bubble_walker;
mod dead_letter_unwrapper;
mod guardian;
mod local_actor_ref_provider;
mod stop_child;
mod system_guardian;
mod system_provider;

pub use actor_of_request::ActorOfRequest;
pub use actor_ref_provider_factory::ActorRefProviderFactory;
pub(crate) use bubble_walker::BubbleWalker;
pub use dead_letter_unwrapper::DeadLetterUnwrapper;
pub(crate) use guardian::Guardian;
pub use local_actor_ref_provider::LocalActorRefProvider;
pub(crate) use stop_child::StopChild;
pub(crate) use system_guardian::SystemGuardian;
pub(crate) use system_provider::SystemProvider;

use alloc::format;
use alloc::string::String;

use fraktor_actor_domain::actor::Address;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::address::AddressDisplay;
use crate::kernel::actor::error::{ActorCreationError, ConfigurationError};
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "actor_ref_provider_test.rs"]
mod tests;

/// Creates the actors of a system and resolves paths to their references.
///
/// Mirrors `org.apache.pekko.actor.ActorRefProvider`
/// (`ActorRefProvider.scala:41-192`). Every system has one, by default the
/// [`LocalActorRefProvider`].
/// Another provider keeps the local one its
/// [`ActorRefProviderFactory`]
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
  /// Completes the provider once the guardians and the loggers of `system` run, and before the system is handed
  /// to its creator.
  ///
  /// Mirrors what a provider adds to `ActorRefProvider.init` after `local.init(system)`
  /// (`RemoteActorRefProvider.scala:235-283`). The local provider is ready before this call.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when the provider cannot start. The system then terminates, and its creator
  /// gets the error (`ActorSystem.scala:1093-1112`).
  fn init(&self, _system: &ActorSystem) -> Result<(), ConfigurationError> {
    Ok(())
  }

  /// Returns the path of the root guardian, which carries no remote address.
  ///
  /// Mirrors `ActorRefProvider.rootPath`.
  fn root_path(&self) -> &ActorPath;

  /// Returns the address other systems reach this system at, or `None` while the
  /// transport of the provider has none yet.
  ///
  /// Mirrors `ActorRefProvider.getDefaultAddress`, which gives `null` until the
  /// transport listens (`ArteryTransport.scala:328`). A provider without a transport
  /// always gives the address of [`root_path`](Self::root_path)
  /// (`ActorRefProvider.scala:768`).
  fn default_address(&self) -> Option<&Address>;

  /// Returns the address a reference of this system carries when it is sent to
  /// `address`, or `None` when this system cannot reach `address`.
  ///
  /// Mirrors `ActorRefProvider.getExternalAddressFor`.
  fn external_address_for(&self, address: &Address) -> Option<Address>;

  /// Returns the reference that a selection at `address` starts from.
  ///
  /// Mirrors `ActorRefProvider.rootGuardianAt`: the root guardian of this system, or what stands for the one of
  /// another system.
  fn root_guardian_at(&self, address: &Address) -> ActorRef;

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

  /// Resolves the text of a path to a reference, or to the dead letters when `path` is not the text of one.
  ///
  /// Mirrors `ActorRefProvider.resolveActorRef(path: String)`.
  fn resolve_actor_ref_str(&self, path: &str) -> ActorRef;

  /// Returns the uid of this system when the provider has one of its own, such as that of its transport.
  ///
  /// Mirrors `ActorRefProvider.systemUid`. Without one the system keeps the uid it drew at its start.
  fn system_uid(&self) -> Option<i64> {
    None
  }

  /// Returns the text of [`default_address`](Self::default_address), and that of the address of
  /// [`root_path`](Self::root_path) while there is none.
  ///
  /// Mirrors `ActorRefProvider.addressString`.
  fn address_string(&self) -> String {
    let address = self.default_address().unwrap_or_else(|| self.root_path().root().address());
    format!("{}", AddressDisplay::new(address))
  }

  /// Returns what takes the messages out of the envelopes of this provider before they become dead letters.
  ///
  /// The system asks once, when it is built. Mirrors the dead letters reference that the remote provider gives to
  /// its local one (`RemoteActorRefProvider.scala:198`).
  fn dead_letter_unwrapper(&self) -> Option<Arc<dyn DeadLetterUnwrapper>> {
    None
  }
}
