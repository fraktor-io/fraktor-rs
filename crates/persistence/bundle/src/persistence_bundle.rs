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
use fraktor_persistence_adaptor_tokio::{TokioJournal, TokioSnapshotStore};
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
  /// Both run on the default persistence dispatchers, so the setup of the system passes its dispatchers
  /// through [`PersistenceDispatchers::define_in`](fraktor_persistence_kernel::extension::PersistenceDispatchers::define_in).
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
}
