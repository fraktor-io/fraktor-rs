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

//! The id of an extension: the key the registry counts it under, and the
//! factory that creates it.

use core::any::Any;

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::extension::{Extension, ExtensionError};
use crate::kernel::actor::ClassicActorSystemProvider;
use crate::kernel::sync::Arc;

/// The id of an extension: the key the registry counts it under, and the
/// factory that creates it.
///
/// Mirrors `org.apache.pekko.actor.ExtensionId`. Pekko tells ids apart by
/// their identity. Here two values of the same id type are the same id, and
/// the second registration returns the instance the first created, unless
/// their [`instance_name`](Self::instance_name) tells them apart. An id
/// that counts its creations therefore carries the counter inside the id
/// value, so that tests running in parallel in one binary do not
/// contaminate each other the way a global counter would.
pub trait ExtensionId: Any + Send + Sync {
  /// The extension this id creates.
  type Ext: Extension;

  /// Creates the extension for `system`.
  ///
  /// Called at most once per system for this id type: a failure is kept
  /// and returned to later requests instead of being retried, as Pekko
  /// keeps the `Throwable` a creation raised. The system is handed over
  /// as `&mut`, so a creation may itself start actors (including named
  /// top-level actors through
  /// [`ActorSystem::actor_of_named`]) and register other extensions.
  ///
  /// Requesting this same id again from inside the creation fails with
  /// an in-progress error by default. The id can provide a kept failure
  /// through [`fail_on_creation_access`](Self::fail_on_creation_access).
  /// A panic propagates to the caller and leaves the id marked as being
  /// created. Pekko keeps the thrown exception and rethrows it.
  ///
  /// # Errors
  ///
  /// Returns the [`ExtensionError`] with which the creation fails. The system
  /// keeps it for later requests.
  fn create_extension(&self, system: &mut ActorSystem) -> Result<Self::Ext, ExtensionError>;

  /// Tells this id apart from others of its type.
  ///
  /// Most id types stand for a Pekko `object` and have one id, so the default
  /// is an empty name. A type whose values are ids of their own, as the
  /// `PluginHolderExtensionId` of Pekko's persistence is, names each of them.
  fn instance_name(&self) -> &str {
    ""
  }

  /// Supplies the failure to keep if a lookup re-enters this creation.
  ///
  /// The default leaves the creation in progress. An extension that needs to
  /// abort startup on re-entry can return the failure both requests will see.
  fn fail_on_creation_access(&self) -> Option<ExtensionError> {
    None
  }

  /// Returns the extension of this id in the classic system behind
  /// `system`, creating it on the first request.
  ///
  /// Mirrors `ExtensionId.apply(system: ClassicActorSystemProvider)` and
  /// `ExtensionId.get(system: ClassicActorSystemProvider)`, which both
  /// register the id with `system.classicSystem`: a classic and a typed
  /// system reach the same registry through
  /// [`ActorSystem::register_extension`], with the same results.
  ///
  /// # Errors
  ///
  /// Returns the failure [`ActorSystem::register_extension`] returns: a
  /// creation failure, kept for later requests, or an in-progress error.
  fn get(&self, system: &mut dyn ClassicActorSystemProvider) -> Result<Arc<Self::Ext>, ExtensionError>
  where
    Self: Sized,
  {
    system.classic_system_mut().register_extension(self)
  }
}
