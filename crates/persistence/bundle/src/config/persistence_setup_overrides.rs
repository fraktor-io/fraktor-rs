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

//! Explicit setup overrides that take precedence over HOCON configuration (`explicitSetupWins`,
//! #1029).

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
  vec::Vec,
};
use core::time::Duration;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_persistence_kernel::{
  classic::{AtLeastOnceDeliveryConfig, InternalStashOverflowStrategy},
  extension::{DurableStateStoreSettings, PluginSettings},
};

/// Programmatic overrides applied on top of HOCON `fraktor.persistence.*` values so explicit
/// setup settings always win over config values, which win over `REFERENCE_CONF` (#1029).
#[derive(Clone, Debug, Default)]
pub struct PersistenceSetupOverrides {
  pub(super) max_concurrent_recoveries: Option<usize>,
  /// The drop of the response in it may panic.
  pub(super) default_internal_stash_overflow_strategy: DropOneByOne<Option<InternalStashOverflowStrategy>>,
  pub(super) journal: Option<String>,
  pub(super) snapshot_store: Option<String>,
  pub(super) auto_start_journals: Option<Vec<String>>,
  pub(super) auto_start_snapshot_stores: Option<Vec<String>>,
  pub(super) publish_plugin_commands: Option<bool>,
  pub(super) at_least_once_delivery: Option<AtLeastOnceDeliveryConfig>,
  pub(super) state_plugin: Option<String>,
  pub(super) state_recovery_timeout: Option<Duration>,
  pub(super) plugins: BTreeMap<String, PluginSettings>,
  pub(super) durable_state_stores: BTreeMap<String, DurableStateStoreSettings>,
}

impl PersistenceSetupOverrides {
  /// Creates an empty override set where all values come from HOCON configuration.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Explicitly overrides `max-concurrent-recoveries`.
  #[must_use]
  pub const fn with_max_concurrent_recoveries(mut self, max_concurrent_recoveries: usize) -> Self {
    self.max_concurrent_recoveries = Some(max_concurrent_recoveries);
    self
  }

  /// Explicitly overrides `internal-stash-overflow-strategy`.
  #[must_use]
  pub fn with_default_internal_stash_overflow_strategy(mut self, strategy: InternalStashOverflowStrategy) -> Self {
    self.default_internal_stash_overflow_strategy = DropOneByOne(Some(strategy));
    self
  }

  /// Explicitly overrides `journal.plugin`.
  #[must_use]
  pub fn with_default_journal(mut self, config_path: &str) -> Self {
    self.journal = Some(config_path.to_string());
    self
  }

  /// Explicitly overrides `snapshot-store.plugin`.
  #[must_use]
  pub fn with_default_snapshot_store(mut self, config_path: &str) -> Self {
    self.snapshot_store = Some(config_path.to_string());
    self
  }

  /// Explicitly overrides `journal.auto-start-journals`.
  #[must_use]
  pub fn with_auto_start_journals<'a>(mut self, config_paths: impl IntoIterator<Item = &'a str>) -> Self {
    self.auto_start_journals = Some(config_paths.into_iter().map(ToString::to_string).collect());
    self
  }

  /// Explicitly overrides `snapshot-store.auto-start-snapshot-stores`.
  #[must_use]
  pub fn with_auto_start_snapshot_stores<'a>(mut self, config_paths: impl IntoIterator<Item = &'a str>) -> Self {
    self.auto_start_snapshot_stores = Some(config_paths.into_iter().map(ToString::to_string).collect());
    self
  }

  /// Explicitly overrides `publish-plugin-commands`.
  #[must_use]
  pub const fn with_publish_plugin_commands(mut self, enabled: bool) -> Self {
    self.publish_plugin_commands = Some(enabled);
    self
  }

  /// Explicitly overrides `at-least-once-delivery.*`.
  #[must_use]
  pub const fn with_at_least_once_delivery(mut self, config: AtLeastOnceDeliveryConfig) -> Self {
    self.at_least_once_delivery = Some(config);
    self
  }

  /// Explicitly overrides `state.plugin`.
  #[must_use]
  pub fn with_default_state_store(mut self, config_path: &str) -> Self {
    self.state_plugin = Some(config_path.to_string());
    self
  }

  /// Explicitly overrides `state-plugin-fallback.recovery-timeout`.
  #[must_use]
  pub const fn with_state_recovery_timeout(mut self, timeout: Duration) -> Self {
    self.state_recovery_timeout = Some(timeout);
    self
  }

  /// Registers an explicit [`PluginSettings`] under `config_path`.
  #[must_use]
  pub fn with_plugin(mut self, config_path: &str, settings: PluginSettings) -> Self {
    self.plugins.insert(config_path.to_string(), settings);
    self
  }

  /// Registers explicit [`DurableStateStoreSettings`] under `config_path`.
  #[must_use]
  pub fn with_durable_state_store(mut self, config_path: &str, settings: DurableStateStoreSettings) -> Self {
    self.durable_state_stores.insert(config_path.to_string(), settings);
    self
  }
}
