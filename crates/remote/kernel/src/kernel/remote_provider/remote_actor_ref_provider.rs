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

//! The provider of a system that other systems can reach (`RemoteActorRefProvider.scala:155-708`).

use alloc::{boxed::Box, string::String};
use core::fmt;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::actor::{
  actor_path::ActorPath,
  actor_ref::ActorRef,
  actor_ref_provider::{ActorOfRequest, ActorRefProvider, DeadLetterUnwrapper, LocalActorRefProvider},
  actor_system::ActorSystem,
  error::{ActorCreationError, ConfigurationError},
};
use fraktor_remote_domain::remote_provider::{ActorOfRoute, MergedScope};

use super::{
  provider_internals::ProviderInternals, provider_start::ProviderStart,
  remote_dead_letter_unwrapper::RemoteDeadLetterUnwrapper, transport::RemoteTransportError,
  RemoteActorRefProviderFactory, RemoteSettings,
};
use crate::kernel::sync::Arc;

/// Leads the paths of this system to its actors, and every other path to a reference that sends through the
/// transport.
///
/// Mirrors `RemoteActorRefProvider`. A clone is a handle to the same provider. It does not keep the system
/// alive, but a handle that outlives the system keeps its transport.
#[derive(Clone)]
pub struct RemoteActorRefProvider {
  internals: Arc<ProviderInternals>,
  factory: Arc<RemoteActorRefProviderFactory>,
}

impl RemoteActorRefProvider {
  pub(super) fn new(
    local: LocalActorRefProvider,
    settings: RemoteSettings,
    factory: RemoteActorRefProviderFactory,
  ) -> Self {
    Self { internals: Arc::new(ProviderInternals::new(local, settings)), factory: Arc::new(factory) }
  }

  /// Resolves the text of a path that a message from another system carried, where `local_address` is the
  /// address of this system that the other one used.
  ///
  /// Mirrors `resolveActorRefWithLocalAddress` (`RemoteActorRefProvider.scala:547-571`). The transport is not
  /// asked for the address, and the reference is not kept.
  #[must_use]
  pub fn resolve_actor_ref_with_local_address(&self, path: &str, local_address: &Address) -> ActorRef {
    self.internals.resolve_towards(path, local_address)
  }

  /// Ends the association with the system at `address` (`RemoteActorRefProvider.scala:691-692`).
  ///
  /// # Errors
  ///
  /// Returns [`RemoteTransportError`] while the provider has no transport yet.
  pub fn quarantine(&self, address: &Address, uid: Option<i64>, reason: &str) -> Result<(), RemoteTransportError> {
    self.internals.running_transport()?.quarantine(address, uid, reason);
    Ok(())
  }
}

impl ActorRefProvider for RemoteActorRefProvider {
  fn init(&self, system: &ActorSystem) -> Result<(), ConfigurationError> {
    ProviderStart::run(&self.internals, &self.factory, system)
  }

  fn root_path(&self) -> &ActorPath {
    self.internals.local.root_path()
  }

  /// The address of the transport, once it listens (`RemoteActorRefProvider.scala:664`).
  fn default_address(&self) -> Option<&Address> {
    self.internals.transport.get().and_then(|transport| transport.default_address())
  }

  fn external_address_for(&self, address: &Address) -> Option<Address> {
    self.internals.external_address_for(address)
  }

  fn root_guardian_at(&self, address: &Address) -> ActorRef {
    self.internals.root_guardian_at(address)
  }

  /// Creates the actor in this system. A deployment cannot name another system yet (#453), so the merged
  /// scope is never a remote one (`RemoteActorRefProvider.scala:420-522`).
  fn actor_of(&self, request: ActorOfRequest<'_>) -> Result<ActorRef, ActorCreationError> {
    let allows_unsafe_use = self.internals.policy.starts_watchers;
    match ActorOfRoute::decide(request.is_local_only(), MergedScope::NotRemote, false, allows_unsafe_use, true) {
      | ActorOfRoute::Local | ActorOfRoute::LocalWithNotice => self.internals.local.actor_of(request),
      | ActorOfRoute::Remote | ActorOfRoute::Refused => {
        Err(ConfigurationError::new(String::from("remote deployment is not available")).into())
      },
    }
  }

  fn resolve_actor_ref(&self, path: &ActorPath) -> ActorRef {
    self.internals.resolve_path(path)
  }

  fn resolve_actor_ref_str(&self, path: &str) -> ActorRef {
    self.internals.resolve_cached(path)
  }

  fn system_uid(&self) -> Option<i64> {
    self.internals.transport.get().map(|transport| transport.system_uid())
  }

  fn address_string(&self) -> String {
    self.internals.address_string()
  }

  fn dead_letter_unwrapper(&self) -> Option<Arc<dyn DeadLetterUnwrapper>> {
    let unwrapper = RemoteDeadLetterUnwrapper::new(Arc::downgrade(&self.internals));
    Some(Arc::from(Box::new(unwrapper) as Box<dyn DeadLetterUnwrapper>))
  }
}

impl fmt::Debug for RemoteActorRefProvider {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("RemoteActorRefProvider").field("address", &self.address_string()).finish_non_exhaustive()
  }
}
