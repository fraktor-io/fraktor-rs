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

//! In-memory [`PersistencePluginRegistry`] for testing erased `plugin_id` resolution.

use std::collections::BTreeMap;

use fraktor_persistence_port::{
  durable_state::DurableStateStorePort,
  journal::JournalPort,
  read_journal::ReadJournalPort,
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  snapshot::SnapshotStorePort,
  PersistencePluginId, PersistencePluginRegistry,
};

/// In-memory [`PersistencePluginRegistry`] holding any concrete persistence plugin implementations
/// behind their erased registry views.
#[derive(Default)]
pub struct InMemoryPluginRegistry {
  journals: BTreeMap<PersistencePluginId, Box<dyn ErasedJournal>>,
  snapshots: BTreeMap<PersistencePluginId, Box<dyn ErasedSnapshotStore>>,
  durable_states: BTreeMap<PersistencePluginId, Box<dyn ErasedDurableStateStore>>,
  read_journals: BTreeMap<PersistencePluginId, Box<dyn ErasedReadJournal>>,
  default_journal: Option<PersistencePluginId>,
  default_snapshot: Option<PersistencePluginId>,
  default_durable_state: Option<PersistencePluginId>,
  default_read_journal: Option<PersistencePluginId>,
}

impl InMemoryPluginRegistry {
  /// Creates an empty plugin registry with no registered plugins or defaults.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Registers a [`JournalPort`] plugin under `id`.
  pub fn register_journal(&mut self, id: PersistencePluginId, journal: impl JournalPort) {
    self.journals.insert(id, Box::new(journal));
  }

  /// Registers a [`SnapshotStorePort`] plugin under `id`.
  pub fn register_snapshot_store(&mut self, id: PersistencePluginId, store: impl SnapshotStorePort) {
    self.snapshots.insert(id, Box::new(store));
  }

  /// Registers a [`DurableStateStorePort`] plugin under `id`.
  pub fn register_durable_state_store(&mut self, id: PersistencePluginId, store: impl DurableStateStorePort) {
    self.durable_states.insert(id, Box::new(store));
  }

  /// Registers a [`ReadJournalPort`] plugin under `id`.
  pub fn register_read_journal(&mut self, id: PersistencePluginId, read_journal: impl ReadJournalPort) {
    self.read_journals.insert(id, Box::new(read_journal));
  }

  /// Sets the default journal plugin identifier returned by [`PersistencePluginRegistry::default_journal_id`].
  pub fn set_default_journal(&mut self, id: PersistencePluginId) {
    self.default_journal = Some(id);
  }

  /// Sets the default snapshot store plugin identifier.
  pub fn set_default_snapshot_store(&mut self, id: PersistencePluginId) {
    self.default_snapshot = Some(id);
  }

  /// Sets the default durable state store plugin identifier.
  pub fn set_default_durable_state_store(&mut self, id: PersistencePluginId) {
    self.default_durable_state = Some(id);
  }

  /// Sets the default read journal plugin identifier.
  pub fn set_default_read_journal(&mut self, id: PersistencePluginId) {
    self.default_read_journal = Some(id);
  }
}

impl PersistencePluginRegistry for InMemoryPluginRegistry {
  fn journal(&mut self, plugin_id: &PersistencePluginId) -> Option<&mut dyn ErasedJournal> {
    self.journals.get_mut(plugin_id).map(|entry| entry.as_mut())
  }

  fn snapshot_store(&mut self, plugin_id: &PersistencePluginId) -> Option<&mut dyn ErasedSnapshotStore> {
    self.snapshots.get_mut(plugin_id).map(|entry| entry.as_mut())
  }

  fn durable_state_store(&mut self, plugin_id: &PersistencePluginId) -> Option<&mut dyn ErasedDurableStateStore> {
    self.durable_states.get_mut(plugin_id).map(|entry| entry.as_mut())
  }

  fn read_journal(&self, plugin_id: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    self.read_journals.get(plugin_id).map(|entry| entry.as_ref())
  }

  fn default_journal_id(&self) -> Option<&PersistencePluginId> {
    self.default_journal.as_ref()
  }

  fn default_snapshot_store_id(&self) -> Option<&PersistencePluginId> {
    self.default_snapshot.as_ref()
  }

  fn default_durable_state_store_id(&self) -> Option<&PersistencePluginId> {
    self.default_durable_state.as_ref()
  }

  fn default_read_journal_id(&self) -> Option<&PersistencePluginId> {
    self.default_read_journal.as_ref()
  }
}
