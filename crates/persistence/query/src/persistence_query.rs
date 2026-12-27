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

//! Actor-system read journal lookup.

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    extension::{Extension, ExtensionError, ExtensionId},
  },
  sync::Arc,
};
use fraktor_persistence_port::{PersistencePluginId, PersistencePluginRegistry};

use crate::{ReadJournalSettings, RegistryReadJournal};

/// Registers the read-side plugin registry once per actor system and registry type.
pub struct PersistenceQuery<R> {
  registry: Arc<R>,
  settings: ReadJournalSettings,
}

impl<R: PersistencePluginRegistry> PersistenceQuery<R> {
  /// Creates the extension identifier for this registry.
  #[must_use]
  pub const fn new(registry: Arc<R>, settings: ReadJournalSettings) -> Self {
    Self { registry, settings }
  }

  /// Resolves a named plugin, returning nothing for an unknown identifier.
  #[must_use]
  pub fn read_journal_for(&self, id: &PersistencePluginId) -> Option<RegistryReadJournal<R>> {
    self.registry.read_journal(id)?;
    Some(RegistryReadJournal::selected(self.registry.clone(), id.clone(), self.settings))
  }
}

impl<R: PersistencePluginRegistry> Extension for PersistenceQuery<R> {}

impl<R: PersistencePluginRegistry> ExtensionId for PersistenceQuery<R> {
  type Ext = Self;
  fn create_extension(&self, _: &mut ActorSystem) -> Result<Self, ExtensionError> {
    Ok(Self::new(self.registry.clone(), self.settings))
  }
}
