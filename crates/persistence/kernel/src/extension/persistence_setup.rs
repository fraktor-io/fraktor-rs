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
use core::time::Duration;

use fraktor_actor_kernel::kernel::{actor::setup::Setup, dispatch::Dispatchers, drop_one_by_one::DropOneByOne};

use super::{DurableStateStoreSettings, PersistenceDispatchers, PersistenceSettings, PluginSettings};
use crate::{
  classic::{AtLeastOnceDeliveryConfig, InternalStashOverflowStrategy},
  journal::inmem::InmemJournal,
  snapshot::{NoSnapshotStore, SnapshotStore},
};

/// Default `pekko.persistence.max-concurrent-recoveries` (`reference.conf:18`).
const DEFAULT_MAX_CONCURRENT_RECOVERIES: usize = 50;

/// Built-in fallback snapshot store plugin path (`reference.conf:53-55`).
const NO_SNAPSHOT_STORE: &str = "pekko.persistence.no-snapshot-store";

/// The part of the system's setup that stands for the section
/// `pekko.persistence` / `fraktor.persistence` and for the sections of the plugins.
///
/// The setup brings the [`PersistenceDispatchers`] along. A system that defines one of them in its own
/// [`Dispatchers`] keeps its definition.
///
/// Without a default journal, only actors that name their journal can persist.
#[derive(Clone, Debug)]
pub struct PersistenceSetup {
  pub(super) max_concurrent_recoveries: usize,
  /// `None` fails the actor. The drop of the response in a strategy of the user may panic.
  default_internal_stash_overflow_strategy: DropOneByOne<Option<InternalStashOverflowStrategy>>,
  pub(super) journal: String,
  pub(super) snapshot_store: String,
  pub(super) auto_start_journals: Vec<String>,
  pub(super) auto_start_snapshot_stores: Vec<String>,
  pub(super) settings: PersistenceSettings,
  pub(super) plugins: BTreeMap<String, PluginSettings>,
  pub(super) durable_state_stores: BTreeMap<String, DurableStateStoreSettings>,
}

impl Default for PersistenceSetup {
  fn default() -> Self {
    let mut plugins = BTreeMap::new();
    plugins.insert(
      NO_SNAPSHOT_STORE.to_string(),
      PluginSettings::new(|_, _| Ok(SnapshotStore::props(NoSnapshotStore::new))),
    );
    plugins.insert(InmemJournal::PLUGIN_ID.to_string(), InmemJournal::plugin_settings());
    Self {
      max_concurrent_recoveries: DEFAULT_MAX_CONCURRENT_RECOVERIES,
      default_internal_stash_overflow_strategy: DropOneByOne(None),
      journal: String::new(),
      snapshot_store: String::new(),
      auto_start_journals: Vec::new(),
      auto_start_snapshot_stores: Vec::new(),
      settings: PersistenceSettings::new(),
      plugins,
      durable_state_stores: BTreeMap::new(),
    }
  }
}

impl PersistenceSetup {
  /// Creates a setup without defaults, with `max-concurrent-recoveries = 50`. It has only the plugins that
  /// need no settings: the store that saves nothing and the [`InmemJournal`] (`reference.conf:53-55,262`).
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Sets how many persistent actors may recover at the same time
  /// (`max-concurrent-recoveries`, default `50`).
  #[must_use]
  pub const fn with_max_concurrent_recoveries(mut self, max_concurrent_recoveries: usize) -> Self {
    self.max_concurrent_recoveries = max_concurrent_recoveries;
    self
  }

  /// Sets the default internal stash overflow strategy (`internal-stash-overflow-strategy`,
  /// `Persistence.scala:253-261`, `reference.conf:23`).
  #[must_use]
  pub fn with_default_internal_stash_overflow_strategy(mut self, strategy: InternalStashOverflowStrategy) -> Self {
    self.default_internal_stash_overflow_strategy = DropOneByOne(Some(strategy));
    self
  }

  /// Stores the settings of a journal or a snapshot store under `config_path`,
  /// in place of earlier ones. The path is also the name of the plugin's actor.
  #[must_use]
  pub fn with_plugin(mut self, config_path: &str, settings: PluginSettings) -> Self {
    self.plugins.insert(config_path.to_string(), settings);
    self
  }

  /// Stores the settings of a durable state store under `config_path`, in place of earlier ones.
  #[must_use]
  pub fn with_durable_state_store(mut self, config_path: &str, settings: DurableStateStoreSettings) -> Self {
    self.durable_state_stores.insert(config_path.to_string(), settings);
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
    self.settings.set_publish_plugin_commands(true);
    self
  }

  /// Sets whether handled plugin commands are published to the event stream
  /// (`publish-plugin-commands`).
  #[must_use]
  pub const fn with_publish_plugin_commands(mut self, enabled: bool) -> Self {
    self.settings.set_publish_plugin_commands(enabled);
    self
  }

  /// Sets the default [`AtLeastOnceDeliveryConfig`] (`at-least-once-delivery.*`).
  #[must_use]
  pub const fn with_at_least_once_delivery(mut self, config: AtLeastOnceDeliveryConfig) -> Self {
    self.settings.set_at_least_once_delivery(config);
    self
  }

  /// Sets the default durable state store plugin path (`state.plugin`).
  #[must_use]
  pub fn with_default_state_store(mut self, config_path: &str) -> Self {
    self.settings = self.settings.with_state_plugin(config_path.to_string());
    self
  }

  /// Sets the fallback durable state store recovery timeout
  /// (`state-plugin-fallback.recovery-timeout`).
  #[must_use]
  pub const fn with_state_recovery_timeout(mut self, timeout: Duration) -> Self {
    self.settings.set_state_recovery_timeout(timeout);
    self
  }

  /// Returns `max-concurrent-recoveries`.
  #[must_use]
  pub const fn max_concurrent_recoveries(&self) -> usize {
    self.max_concurrent_recoveries
  }

  /// Returns the default internal stash overflow strategy.
  #[must_use]
  pub const fn default_internal_stash_overflow_strategy(&self) -> &InternalStashOverflowStrategy {
    match &self.default_internal_stash_overflow_strategy.0 {
      | Some(strategy) => strategy,
      | None => &InternalStashOverflowStrategy::ThrowOverflowException,
    }
  }

  /// Returns the default journal plugin path (`journal.plugin`), or `""` when unset.
  #[must_use]
  pub fn default_journal(&self) -> &str {
    &self.journal
  }

  /// Returns the default snapshot store plugin path (`snapshot-store.plugin`), or `""` when unset.
  #[must_use]
  pub fn default_snapshot_store(&self) -> &str {
    &self.snapshot_store
  }

  /// Returns the list of journal plugin paths auto-started with the extension.
  #[must_use]
  pub fn auto_start_journals(&self) -> &[String] {
    &self.auto_start_journals
  }

  /// Returns the list of snapshot store plugin paths auto-started with the extension.
  #[must_use]
  pub fn auto_start_snapshot_stores(&self) -> &[String] {
    &self.auto_start_snapshot_stores
  }

  /// Returns the extension-level [`PersistenceSettings`].
  #[must_use]
  pub const fn settings(&self) -> &PersistenceSettings {
    &self.settings
  }

  /// Looks up the registered [`DurableStateStoreSettings`] for `config_path`.
  #[must_use]
  pub fn durable_state_store(&self, config_path: &str) -> Option<&DurableStateStoreSettings> {
    self.durable_state_stores.get(config_path)
  }

  /// Looks up registered [`PluginSettings`] for `config_path`.
  #[must_use]
  pub fn plugin(&self, config_path: &str) -> Option<&PluginSettings> {
    self.plugins.get(config_path)
  }
}

impl Setup for PersistenceSetup {
  /// Returns the section `pekko.persistence.dispatchers` (`reference.conf:74-95`).
  fn default_dispatchers(&self) -> Option<Dispatchers> {
    Some(PersistenceDispatchers::defaults())
  }
}
