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

//! The key of one durable state store of an actor system.

use alloc::{borrow::ToOwned, string::String};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{ActorSystem, WeakActorSystem},
    extension::{ExtensionError, ExtensionId},
  },
  serialization::SerializationExtension,
};

use super::DurableStateStoreSettings;
use crate::durable_state::DurableStateStore;

/// The key under which an actor system keeps the store of one path (`PersistencePlugin.scala:61-77`).
///
/// The registry of extensions creates the store once with the settings of the first lookup, makes
/// others wait for it meanwhile, and keeps its failure.
pub(super) struct DurableStateStoreExtensionId {
  config_path: String,
  settings: DurableStateStoreSettings,
}

impl DurableStateStoreExtensionId {
  pub(super) fn new(config_path: &str, settings: &DurableStateStoreSettings) -> Self {
    Self { config_path: config_path.to_owned(), settings: settings.clone() }
  }

  pub(super) fn create(&self, system: &WeakActorSystem) -> Result<DurableStateStore, ExtensionError> {
    let store = self.settings.create(system, &self.config_path)?;
    Ok(DurableStateStore::new(store, system.extension(&SerializationExtension)?))
  }
}

impl ExtensionId for DurableStateStoreExtensionId {
  type Ext = DurableStateStore;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<DurableStateStore, ExtensionError> {
    self.create(&system.downgrade())
  }

  fn instance_name(&self) -> &str {
    &self.config_path
  }
}
