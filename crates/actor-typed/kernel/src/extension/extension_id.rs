// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Identifier and factory for a typed actor system extension.

use alloc::sync::Arc;
use core::{any::Any, convert::Infallible};

use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;

use crate::{
  actor_system::ActorSystem,
  extension::{Extension, ExtensionKey},
};

/// Identifier and factory for a typed extension (`org.apache.pekko.actor.typed.ExtensionId`).
pub trait ExtensionId: Any + Send + Sync {
  /// Concrete extension type created by this identifier.
  type Ext: Extension;

  /// Registry key for this identifier; defaults to [`ExtensionKey::of_type`].
  fn key(&self) -> ExtensionKey
  where
    Self: Sized,
  {
    ExtensionKey::of_type::<Self>()
  }

  /// Creates the extension instance for `system` (`ExtensionId.createExtension`).
  ///
  /// # Errors
  ///
  /// Returns the [`ExtensionError`] that the implementation gives when it cannot
  /// create the extension. The system keeps it and returns it for every later
  /// request.
  fn create_extension(&self, system: &ActorSystem<Infallible>) -> Result<Self::Ext, ExtensionError>;

  /// Looks up or creates this extension on `system` (`ExtensionId.apply`).
  ///
  /// # Errors
  ///
  /// Returns the [`ExtensionError`] that [`ActorSystem::register_extension`] returns.
  fn apply<T: Send + 'static>(&self, system: &ActorSystem<T>) -> Result<Arc<Self::Ext>, ExtensionError>
  where
    Self: Sized,
  {
    system.register_extension(self)
  }

  /// Java-style accessor delegating to [`ActorSystem::register_extension`] (`ExtensionId.get`).
  ///
  /// # Errors
  ///
  /// Returns the [`ExtensionError`] that [`ActorSystem::register_extension`] returns.
  fn get<T: Send + 'static>(&self, system: &ActorSystem<T>) -> Result<Arc<Self::Ext>, ExtensionError>
  where
    Self: Sized,
  {
    system.register_extension(self)
  }
}
