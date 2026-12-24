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

//! The persistence settings of an actor system.

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
  vec::Vec,
};

use fraktor_actor_kernel::kernel::actor::setup::Setup;

use super::PluginSettings;
use crate::snapshot::{NoSnapshotStore, SnapshotStore};

/// Default `pekko.persistence.max-concurrent-recoveries` (`reference.conf:18`).
const DEFAULT_MAX_CONCURRENT_RECOVERIES: usize = 50;

/// Built-in fallback snapshot store plugin path (`reference.conf:53-55`).
const NO_SNAPSHOT_STORE: &str = "pekko.persistence.no-snapshot-store";

/// The part of the system's setup that stands for the section
/// `pekko.persistence` and for the sections of the plugins.
///
/// Without a default journal, only actors that name their journal can persist.
#[derive(Clone, Debug)]
pub struct PersistenceSetup {
  pub(super) max_concurrent_recoveries: usize,
  pub(super) journal: String,
  pub(super) snapshot_store: String,
  pub(super) auto_start_journals: Vec<String>,
  pub(super) auto_start_snapshot_stores: Vec<String>,
  pub(super) publish_plugin_commands: bool,
  pub(super) plugins: BTreeMap<String, PluginSettings>,
}

impl Default for PersistenceSetup {
  fn default() -> Self {
    let mut plugins = BTreeMap::new();
    plugins.insert(
      NO_SNAPSHOT_STORE.to_string(),
      PluginSettings::new(|_, _| Ok(SnapshotStore::props(NoSnapshotStore::new))),
    );
    Self {
      max_concurrent_recoveries: DEFAULT_MAX_CONCURRENT_RECOVERIES,
      journal: String::new(),
      snapshot_store: String::new(),
      auto_start_journals: Vec::new(),
      auto_start_snapshot_stores: Vec::new(),
      publish_plugin_commands: false,
      plugins,
    }
  }
}

impl PersistenceSetup {
  /// Creates a setup without plugins and without defaults, with `max-concurrent-recoveries = 50`.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Sets how many persistent actors may recover at the same time
  /// (`pekko.persistence.max-concurrent-recoveries`, default `50`).
  #[must_use]
  pub const fn with_max_concurrent_recoveries(mut self, max_concurrent_recoveries: usize) -> Self {
    self.max_concurrent_recoveries = max_concurrent_recoveries;
    self
  }

  /// Stores the settings of a journal or a snapshot store under `config_path`,
  /// in place of earlier ones. The path is also the name of the plugin's actor.
  #[must_use]
  pub fn with_plugin(mut self, config_path: &str, settings: PluginSettings) -> Self {
    self.plugins.insert(config_path.to_string(), settings);
    self
  }

  /// Uses the plugin at `config_path` where no journal is named
  /// (`journal.plugin`).
  #[must_use]
  pub fn with_default_journal(mut self, config_path: &str) -> Self {
    self.journal = config_path.to_string();
    self
  }

  /// Uses the plugin at `config_path` where no snapshot store is named
  /// (`snapshot-store.plugin`).
  #[must_use]
  pub fn with_default_snapshot_store(mut self, config_path: &str) -> Self {
    self.snapshot_store = config_path.to_string();
    self
  }

  /// Starts the journals at `config_paths` together with the extension
  /// (`journal.auto-start-journals`). An empty path stands for the default.
  #[must_use]
  pub fn with_auto_start_journals<'a>(mut self, config_paths: impl IntoIterator<Item = &'a str>) -> Self {
    self.auto_start_journals = config_paths.into_iter().map(ToString::to_string).collect();
    self
  }

  /// Starts the snapshot stores at `config_paths` together with the extension
  /// (`snapshot-store.auto-start-snapshot-stores`). An empty path stands for
  /// the default.
  #[must_use]
  pub fn with_auto_start_snapshot_stores<'a>(mut self, config_paths: impl IntoIterator<Item = &'a str>) -> Self {
    self.auto_start_snapshot_stores = config_paths.into_iter().map(ToString::to_string).collect();
    self
  }

  /// Publishes each command that a plugin has handled to the event stream, for
  /// tests that wait for it (`publish-plugin-commands`).
  #[must_use]
  pub const fn with_published_plugin_commands(mut self) -> Self {
    self.publish_plugin_commands = true;
    self
  }
}

impl Setup for PersistenceSetup {}
