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

//! Entry point connecting storage plugins with typed event sourced behaviors.

#[cfg(feature = "std")]
use std::path::Path;

#[cfg(feature = "std")]
use fraktor_persistence::PersistenceBundle;
use fraktor_persistence_kernel::extension::{PersistenceSetup, PluginSettings};
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_kernel::behavior::EventSourcedBehavior;

/// One journal and one snapshot store for typed persistent actors, with the ids that select them.
///
/// [`register`](Self::register) adds the plugins to the setup of the actor system, and
/// [`bind`](Self::bind) makes a behavior use them. The ids are given once, so the behavior cannot name a
/// plugin that the setup does not have. A system can register several bundles.
#[derive(Clone, Debug)]
pub struct PersistenceTypedBundle {
  journal_id: PersistencePluginId,
  journal: PluginSettings,
  snapshot_store_id: PersistencePluginId,
  snapshot_store: PluginSettings,
}

impl PersistenceTypedBundle {
  /// Combines a journal and a snapshot store of any kind.
  ///
  /// # Panics
  ///
  /// Panics when both ids are equal, because a setup keeps one plugin for each id.
  #[must_use]
  pub fn new(
    journal_id: PersistencePluginId,
    journal: PluginSettings,
    snapshot_store_id: PersistencePluginId,
    snapshot_store: PluginSettings,
  ) -> Self {
    assert_ne!(journal_id, snapshot_store_id, "the journal and the snapshot store need different plugin ids");
    Self { journal_id, journal, snapshot_store_id, snapshot_store }
  }

  /// Stores events in files under `root/journal` and snapshots in files under `root/snapshots`, as
  /// [`PersistenceBundle::file_persistence_setup`] does.
  ///
  /// The file work needs a thread pool, so the default dispatcher of the actor system must have an
  /// executor.
  ///
  /// # Panics
  ///
  /// Panics as [`new`](Self::new) does.
  #[cfg(feature = "std")]
  #[must_use]
  pub fn file(root: impl AsRef<Path>, journal_id: PersistencePluginId, snapshot_store_id: PersistencePluginId) -> Self {
    let root = root.as_ref();
    Self::new(
      journal_id,
      PersistenceBundle::file_journal_plugin(root.join("journal")),
      snapshot_store_id,
      PersistenceBundle::local_snapshot_store_plugin(root.join("snapshots")),
    )
  }

  /// Adds both plugins to `setup`, which can come from code or from a configuration.
  ///
  /// The default plugins of `setup` stay as they are.
  #[must_use]
  pub fn register(&self, setup: PersistenceSetup) -> PersistenceSetup {
    setup
      .with_plugin(self.journal_id.as_str(), self.journal.clone())
      .with_plugin(self.snapshot_store_id.as_str(), self.snapshot_store.clone())
  }

  /// Makes `behavior` use both plugins, in place of the default ones or of those it named before
  /// (`withJournalPluginId` and `withSnapshotPluginId`, `EventSourcedBehavior.scala:156-164`).
  pub fn bind<M, E, S>(&self, behavior: EventSourcedBehavior<M, E, S>) -> EventSourcedBehavior<M, E, S>
  where
    M: Clone + Send + 'static,
    E: Send + 'static,
    S: Clone + Send + Sync + 'static,
  {
    behavior.with_journal_plugin_id(self.journal_id.clone()).with_snapshot_plugin_id(self.snapshot_store_id.clone())
  }
}
