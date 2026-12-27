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

//! Entry point wiring file-based and Tokio-backed persistence plugins into [`PersistenceSetup`].

use std::path::{Path, PathBuf};

use fraktor_persistence_adaptor_std::storage::{FileJournal, LocalSnapshotStore};
#[cfg(feature = "tokio")]
use fraktor_persistence_adaptor_tokio::{TokioJournal, TokioPluginExecutor, TokioSnapshotStore};
use fraktor_persistence_kernel::extension::{PersistenceSetup, PluginSettings};
#[cfg(feature = "tokio")]
use fraktor_persistence_port::{journal::JournalPort, snapshot::SnapshotStorePort};
#[cfg(feature = "tokio")]
use tokio::runtime::Handle;

/// Entry point wiring `fraktor-persistence-adaptor-std` and `fraktor-persistence-adaptor-tokio`
/// plugins into the actor-based [`PersistenceSetup`] extension (#2587, #2799).
#[derive(Debug, Clone, Copy, Default)]
pub struct PersistenceBundle;

impl PersistenceBundle {
  /// Builds [`PluginSettings`] for a [`FileJournal`] rooted at `root`.
  #[must_use]
  pub fn file_journal_plugin(root: impl Into<PathBuf>) -> PluginSettings {
    FileJournal::plugin_settings(root)
  }

  /// Builds [`PluginSettings`] for a [`LocalSnapshotStore`] rooted at `root`.
  #[must_use]
  pub fn local_snapshot_store_plugin(root: impl Into<PathBuf>) -> PluginSettings {
    LocalSnapshotStore::plugin_settings(root)
  }

  /// Creates a [`PersistenceSetup`] configured with a default [`FileJournal`] under
  /// `root/journal` and a default [`LocalSnapshotStore`] under `root/snapshots`.
  ///
  /// Both run on the default persistence dispatchers, which the returned setup brings along.
  #[must_use]
  pub fn file_persistence_setup(root: impl AsRef<Path>, journal_id: &str, snapshot_id: &str) -> PersistenceSetup {
    let base = root.as_ref();
    PersistenceSetup::new()
      .with_plugin(journal_id, Self::file_journal_plugin(base.join("journal")))
      .with_default_journal(journal_id)
      .with_plugin(snapshot_id, Self::local_snapshot_store_plugin(base.join("snapshots")))
      .with_default_snapshot_store(snapshot_id)
  }

  /// Builds [`PluginSettings`] for a Tokio-backed [`JournalPort`] entering `handle` on every poll.
  #[cfg(feature = "tokio")]
  #[must_use]
  pub fn tokio_journal_plugin<J: JournalPort>(
    handle: Handle,
    create: impl Fn() -> J + Send + Sync + 'static,
  ) -> PluginSettings {
    TokioJournal::plugin_settings(handle, create)
  }

  /// Builds [`PluginSettings`] for a Tokio-backed [`SnapshotStorePort`] entering `handle` on every poll.
  #[cfg(feature = "tokio")]
  #[must_use]
  pub fn tokio_snapshot_store_plugin<S: SnapshotStorePort>(
    handle: Handle,
    create: impl Fn() -> S + Send + Sync + 'static,
  ) -> PluginSettings {
    TokioSnapshotStore::plugin_settings(handle, create)
  }

  /// Runs journal calls on the dedicated Tokio workers owned by `executor`.
  /// Keep the owner until actor system termination to allow final user writes.
  /// Shutdown waits for accepted calls before stopping the plugin dispatcher.
  #[cfg(feature = "tokio")]
  #[must_use]
  pub fn tokio_owned_journal_plugin<J: JournalPort>(
    executor: &TokioPluginExecutor,
    create: impl Fn() -> J + Send + Sync + 'static,
  ) -> PluginSettings {
    TokioJournal::owned_plugin_settings(executor, create)
  }

  /// Runs snapshot calls on the dedicated Tokio workers owned by `executor`.
  /// The owner may be shared with journals. Close it after system termination
  /// so that snapshots submitted during user shutdown can still start.
  #[cfg(feature = "tokio")]
  #[must_use]
  pub fn tokio_owned_snapshot_store_plugin<S: SnapshotStorePort>(
    executor: &TokioPluginExecutor,
    create: impl Fn() -> S + Send + Sync + 'static,
  ) -> PluginSettings {
    TokioSnapshotStore::owned_plugin_settings(executor, create)
  }
}
