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

//! Setup entry that overrides the factory of a typed extension.

use alloc::sync::Arc;
use core::{convert::Infallible, fmt};

use fraktor_actor_kernel::kernel::actor::{extension::ExtensionError, setup::Setup};

use crate::{
  actor_system::ActorSystem,
  extension::{ExtensionId, ExtensionKey},
};

type ExtensionFactory<E> =
  Arc<dyn Fn(&ActorSystem<Infallible>) -> Result<<E as ExtensionId>::Ext, ExtensionError> + Send + Sync>;

/// Overrides the factory of typed extension `E` (`org.apache.pekko.actor.typed.ExtensionSetup`).
pub struct ExtensionSetup<E: ExtensionId> {
  ext_id_key: ExtensionKey,
  factory: ExtensionFactory<E>,
}

impl<E: ExtensionId> ExtensionSetup<E> {
  /// Creates an override setup for `ext_id`.
  pub fn new<F>(ext_id: &E, factory: F) -> Self
  where
    F: Fn(&ActorSystem<Infallible>) -> Result<E::Ext, ExtensionError> + Send + Sync + 'static,
  {
    Self { ext_id_key: ext_id.key(), factory: Arc::new(factory) }
  }

  /// Returns the overridden [`ExtensionKey`].
  #[must_use]
  pub const fn ext_id_key(&self) -> ExtensionKey {
    self.ext_id_key
  }

  pub(crate) fn create_extension(&self, system: &ActorSystem<Infallible>) -> Result<E::Ext, ExtensionError> {
    (self.factory)(system)
  }
}

impl<E: ExtensionId> fmt::Debug for ExtensionSetup<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ExtensionSetup").field("ext_id_key", &self.ext_id_key).finish()
  }
}

impl<E: ExtensionId> Setup for ExtensionSetup<E> {}
