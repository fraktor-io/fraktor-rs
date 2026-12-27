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

use fraktor_actor_kernel_domain::actor::Address;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_ref_provider::{ActorOfRequest, ActorRefProvider};
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::executor::SharedTables;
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

  fn system(&self) -> Option<Arc<SharedTables>> {
    self.system.get()?.upgrade()
  }
}

impl ActorRefProvider for LocalActorRefProvider {
  fn root_path(&self) -> &ActorPath {
    &self.root_path
  }

  fn default_address(&self) -> &Address {
    self.root_path.root().address()
  }

  fn external_address_for(&self, address: &Address) -> Option<Address> {
    (address == self.default_address()).then(|| address.clone())
  }

  fn actor_of(&self, request: ActorOfRequest<'_>) -> Result<ActorRef, ActorCreationError> {
    SharedTables::create_requested(request)
  }

  /// Resolves `path` in the tree of the system.
  ///
  /// # Panics
  ///
  /// Panics while the system is not built yet and once it is gone.
  fn resolve_actor_ref(&self, path: &ActorPath) -> ActorRef {
    let Some(system) = self.system() else {
      panic!("the actor system {} is gone or not built yet", self.default_address().system());
    };
    system.resolve_local_actor_ref(path)
  }
}

impl fmt::Debug for LocalActorRefProvider {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("LocalActorRefProvider").field("root_path", &self.root_path).finish_non_exhaustive()
  }
}
