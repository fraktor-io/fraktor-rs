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

//! The provider that creates every actor in the system itself.

use core::fmt;

use fraktor_actor_domain::actor::Address;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_ref_provider::{ActorOfRequest, ActorRefProvider};
use crate::kernel::actor::error::{ActorCreationError, ConfigurationError};
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, Weak};

#[cfg(test)]
#[path = "local_actor_ref_provider_test.rs"]
mod tests;

/// Creates the actors of a system in the system itself and resolves its paths.
///
/// Mirrors `org.apache.pekko.actor.LocalActorRefProvider`. The system makes it,
/// and an
/// [`ActorRefProviderFactory`](crate::kernel::actor::actor_ref_provider::ActorRefProviderFactory)
/// gets a handle to it to build another provider on.
///
/// It does not keep the system alive. As in Pekko it is made before the system
/// and gets to know the system afterwards (`init`,
/// `ActorRefProvider.scala:620-628`).
#[derive(Clone)]
pub struct LocalActorRefProvider {
  root_path: ActorPath,
  system: Arc<spin::Once<Weak<SharedTables>>>,
}

impl LocalActorRefProvider {
  /// Creates the provider of the system whose root guardian is at `root_path`.
  pub(crate) fn new(root_path: ActorPath) -> Self {
    Self { root_path, system: Arc::new(spin::Once::new()) }
  }

  /// Makes the system known, once.
  pub(crate) fn init(&self, system: Weak<SharedTables>) {
    self.system.call_once(|| system);
  }

  /// Returns the system without keeping it alive.
  pub(crate) fn owner(&self) -> Weak<SharedTables> {
    self.system.get().cloned().unwrap_or_default()
  }

  fn own_address(&self) -> &Address {
    self.root_path.root().address()
  }

  fn system(&self) -> Arc<SharedTables> {
    self
      .owner()
      .upgrade()
      .unwrap_or_else(|| panic!("the actor system {} is gone or not built yet", self.own_address().system()))
  }

  /// Returns the root guardian of the system.
  ///
  /// Mirrors `LocalActorRefProvider.rootGuardian`.
  ///
  /// # Panics
  ///
  /// Panics while the system is not built yet and once it is gone.
  pub fn root_guardian(&self) -> ActorRef {
    self.system().root_guardian().clone()
  }

  /// Returns the guardian of `/system`.
  ///
  /// Mirrors `LocalActorRefProvider.systemGuardian`.
  ///
  /// # Panics
  ///
  /// Panics while the system is not built yet and once it is gone.
  pub fn system_guardian(&self) -> ActorRef {
    self.system().system_guardian_handle()
  }

  /// Returns the dead letters of the system.
  ///
  /// Mirrors `LocalActorRefProvider.deadLetters`.
  ///
  /// # Panics
  ///
  /// Panics while the system is not built yet and once it is gone.
  pub fn dead_letters(&self) -> ActorRef {
    self.system().dead_letters()
  }

  /// Returns a reference to `path` that stands for no actor.
  ///
  /// Mirrors `new EmptyLocalActorRef(provider, path, eventStream)`.
  ///
  /// # Panics
  ///
  /// Panics while the system is not built yet and once it is gone.
  pub fn empty_ref(&self, path: ActorPath) -> ActorRef {
    self.system().empty_ref_at(path)
  }

  /// Resolves the elements of `path` below the root guardian of this system, whatever the address of `path` is.
  ///
  /// Mirrors `local.resolveActorRef(rootGuardian, elems)` (`ActorRefProvider.scala:650-664`), with which a remote
  /// provider resolves a path that carries the address of its transport.
  ///
  /// # Panics
  ///
  /// Panics while the system is not built yet and once it is gone.
  pub fn resolve_elements(&self, path: &ActorPath) -> ActorRef {
    self.resolve_actor_ref(&path.below(&self.root_path))
  }

  /// Runs `handler` for what is sent to `/<name>`, next to the guardians, and returns the reference.
  ///
  /// Mirrors `LocalActorRefProvider.registerExtraNames` (`ActorRefProvider.scala:507-515, 552-558`), which the
  /// remote provider calls once for its daemon. Paths and selections find the reference, and it ends with the
  /// root guardian.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when the root guardian takes no more names because the system ends.
  ///
  /// # Panics
  ///
  /// Panics while the system is not built yet and once it is gone.
  pub fn register_extra_name<H>(&self, name: &str, handler: H) -> Result<ActorRef, ConfigurationError>
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    self.system().function_ref_below_root(name, handler)
  }
}

impl ActorRefProvider for LocalActorRefProvider {
  fn root_path(&self) -> &ActorPath {
    &self.root_path
  }

  fn default_address(&self) -> Option<&Address> {
    Some(self.own_address())
  }

  fn external_address_for(&self, address: &Address) -> Option<Address> {
    (address == self.own_address()).then(|| address.clone())
  }

  fn actor_of(&self, request: ActorOfRequest<'_>) -> Result<ActorRef, ActorCreationError> {
    SharedTables::create_requested(request)
  }

  /// Returns the root guardian for the address of this system, and the dead letters for any other
  /// (`ActorRefProvider.scala:561-563`).
  ///
  /// # Panics
  ///
  /// Panics while the system is not built yet and once it is gone.
  fn root_guardian_at(&self, address: &Address) -> ActorRef {
    self.system().local_root_guardian_at(address)
  }

  /// Resolves `path` in the tree of the system.
  ///
  /// # Panics
  ///
  /// Panics while the system is not built yet and once it is gone.
  fn resolve_actor_ref(&self, path: &ActorPath) -> ActorRef {
    self.system().resolve_local_actor_ref(path)
  }

  /// Resolves the text of a path of this system (`ActorRefProvider.scala:629-634`).
  ///
  /// # Panics
  ///
  /// Panics while the system is not built yet and once it is gone.
  fn resolve_actor_ref_str(&self, path: &str) -> ActorRef {
    self.system().resolve_local_actor_ref_str(path)
  }
}

impl fmt::Debug for LocalActorRefProvider {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("LocalActorRefProvider").field("root_path", &self.root_path).finish_non_exhaustive()
  }
}
