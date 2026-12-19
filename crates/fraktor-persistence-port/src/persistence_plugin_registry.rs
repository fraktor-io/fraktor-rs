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

//! Type-safe registry contract for resolving persistence plugins by identifier.

use crate::{
  read_journal::ReadJournalPort,
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedSnapshotStore},
  PersistencePluginId,
};

/// Resolves registered persistence plugins by [`PersistencePluginId`].
///
/// Lookup returns borrowed trait objects rather than `Arc` so the port remains compatible with
/// `no_std` targets that lack pointer-sized atomics.
pub trait PersistencePluginRegistry: Send + Sync + 'static {
  /// Lends the journal registered under `plugin_id` to its owner for exclusive dispatch.
  /// The owner can borrow the selected journal immutably for concurrent reads.
  ///
  /// The owner cannot select another plugin while the write future is live.
  ///
  /// ```compile_fail,E0499
  /// use fraktor_persistence_port::{PersistencePluginId, PersistencePluginRegistry};
  /// fn overlap(registry: &mut dyn PersistencePluginRegistry, id: &PersistencePluginId) {
  ///   let write = registry.journal(id).unwrap().write_messages_erased(Vec::new());
  ///   drop(registry.journal(id));
  ///   drop(write);
  /// }
  /// ```
  fn journal(&mut self, plugin_id: &PersistencePluginId) -> Option<&mut dyn ErasedJournal>;

  /// Lends the selected snapshot store to its owner. The owner can share it for loads.
  ///
  /// ```compile_fail,E0499
  /// use fraktor_persistence_port::{PersistencePluginId, PersistencePluginRegistry};
  /// fn overlap(registry: &mut dyn PersistencePluginRegistry, id: &PersistencePluginId) {
  ///   let delete = registry.snapshot_store(id).unwrap().delete_snapshot_erased("orders", 1, None);
  ///   drop(registry.snapshot_store(id));
  ///   drop(delete);
  /// }
  /// ```
  fn snapshot_store(&mut self, plugin_id: &PersistencePluginId) -> Option<&mut dyn ErasedSnapshotStore>;

  /// Lends the selected durable state store to its owner. Reads can share this borrow.
  ///
  /// ```compile_fail,E0499
  /// use fraktor_persistence_port::{PersistencePluginId, PersistencePluginRegistry};
  /// fn overlap(registry: &mut dyn PersistencePluginRegistry, id: &PersistencePluginId) {
  ///   let delete = registry.durable_state_store(id).unwrap().delete_object_erased("orders", None);
  ///   drop(registry.durable_state_store(id));
  ///   drop(delete);
  /// }
  /// ```
  fn durable_state_store(&mut self, plugin_id: &PersistencePluginId) -> Option<&mut dyn ErasedDurableStateStore>;

  /// Returns the read journal plugin registered under `plugin_id`, if any.
  fn read_journal(&self, plugin_id: &PersistencePluginId) -> Option<&dyn ReadJournalPort>;

  /// Returns the default journal plugin identifier, if configured.
  fn default_journal_id(&self) -> Option<&PersistencePluginId> {
    None
  }

  /// Returns the default snapshot store plugin identifier, if configured.
  fn default_snapshot_store_id(&self) -> Option<&PersistencePluginId> {
    None
  }

  /// Returns the default durable state store plugin identifier, if configured.
  fn default_durable_state_store_id(&self) -> Option<&PersistencePluginId> {
    None
  }

  /// Returns the default read journal plugin identifier, if configured.
  fn default_read_journal_id(&self) -> Option<&PersistencePluginId> {
    None
  }
}
