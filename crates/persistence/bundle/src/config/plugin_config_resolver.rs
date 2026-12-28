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

//! Plugin fallback configuration resolution and `PluginSettings` mapping from HOCON
//! (`Persistence.scala:174-199,441-450`, `reference.conf:97-235`).

use alloc::{
  format,
  string::{String, ToString},
};

use fraktor_actor_kernel::kernel::{
  actor::{extension::ExtensionError, Props},
  dispatch::DEFAULT_DISPATCHER_ID,
  pattern::circuit_breaker::config::CircuitBreakerSettings,
};
use fraktor_config_kernel::Config;
use fraktor_persistence_kernel::{
  extension::PluginSettings,
  journal::{JournalSettings, ReplayFilterSettings},
  replay::ReplayFilterMode,
  snapshot::SnapshotStoreSettings,
};

use super::PersistenceConfigError;
use crate::REFERENCE_CONF;

#[cfg(test)]
#[path = "plugin_config_resolver_test.rs"]
mod tests;

/// Resolves `fraktor.persistence.*` plugin sections against `REFERENCE_CONF`, plugin fallbacks,
/// and optional runtime overrides (`Persistence.scala:174-199,441-450`).
#[derive(Clone, Copy, Debug, Default)]
pub struct PluginConfigResolver;

impl PluginConfigResolver {
  /// Canonical default dispatcher key used in `REFERENCE_CONF`.
  pub const DEFAULT_DISPATCHER_CONFIG_VALUE: &str = "fraktor.actor.default-dispatcher";
  /// Fallback path for journal plugins (`reference.conf:97-174`).
  pub const JOURNAL_FALLBACK_PATH: &str = "fraktor.persistence.journal-plugin-fallback";
  /// Fallback path for snapshot store plugins (`reference.conf:176-210`).
  pub const SNAPSHOT_STORE_FALLBACK_PATH: &str = "fraktor.persistence.snapshot-store-plugin-fallback";
  /// Fallback path for durable state store plugins (`reference.conf:230-234`).
  pub const STATE_FALLBACK_PATH: &str = "fraktor.persistence.state-plugin-fallback";

  /// Parses and resolves the bundled persistence [`REFERENCE_CONF`].
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceConfigError`] if parsing or resolving `REFERENCE_CONF` fails.
  pub fn reference_config() -> Result<Config, PersistenceConfigError> {
    Ok(Config::parse_str(REFERENCE_CONF)?.resolve()?)
  }

  /// Layers `config` on top of [`REFERENCE_CONF`] and resolves substitutions.
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceConfigError`] if resolution fails.
  pub fn merge_with_reference(config: &Config) -> Result<Config, PersistenceConfigError> {
    let reference = Self::reference_config()?;
    Ok(config.with_fallback(&reference).resolve()?)
  }

  /// Resolves a journal plugin configuration section at `plugin_path` with fallback to
  /// [`Self::JOURNAL_FALLBACK_PATH`], applying `runtime_config` at highest precedence
  /// (`Persistence.scala:175,186-191,441-447`).
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceConfigError::PluginNotFound`] when `plugin_path` is empty or absent
  /// from the merged configuration, or [`PersistenceConfigError::Config`] on resolution errors.
  pub fn resolve_journal_section(
    system_config: &Config,
    plugin_path: &str,
    runtime_config: Option<&Config>,
  ) -> Result<Config, PersistenceConfigError> {
    Self::resolve_plugin_section(system_config, plugin_path, Self::JOURNAL_FALLBACK_PATH, "Journal", runtime_config)
  }

  /// Resolves a snapshot store plugin configuration section at `plugin_path` with fallback to
  /// [`Self::SNAPSHOT_STORE_FALLBACK_PATH`], applying `runtime_config` at highest precedence
  /// (`Persistence.scala:178,186-191,441-447`).
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceConfigError::PluginNotFound`] when `plugin_path` is empty or absent
  /// from the merged configuration, or [`PersistenceConfigError::Config`] on resolution errors.
  pub fn resolve_snapshot_store_section(
    system_config: &Config,
    plugin_path: &str,
    runtime_config: Option<&Config>,
  ) -> Result<Config, PersistenceConfigError> {
    Self::resolve_plugin_section(
      system_config,
      plugin_path,
      Self::SNAPSHOT_STORE_FALLBACK_PATH,
      "Snapshot store",
      runtime_config,
    )
  }

  /// Extracts `(dispatcher_id, JournalSettings)` from a resolved journal plugin section.
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceConfigError`] when any setting has an invalid type or out-of-range value.
  pub fn journal_settings_from_section(section: &Config) -> Result<(String, JournalSettings), PersistenceConfigError> {
    let dispatcher = map_dispatcher_id(&section.get_string("plugin-dispatcher")?);
    let breaker = read_circuit_breaker(section)?;
    let write_response_global_order = section.get_bool("write-response-global-order")?;
    let replay_batch_size = read_non_negative_u64(section, "replay-batch-size")?;
    let recovery_event_timeout = section.get_duration("recovery-event-timeout")?;
    let replay_filter = read_replay_filter(section)?;
    let settings = JournalSettings::new()
      .with_circuit_breaker(breaker)
      .with_write_response_global_order(write_response_global_order)
      .with_replay_batch_size(replay_batch_size)
      .with_recovery_event_timeout(recovery_event_timeout)
      .with_replay_filter(replay_filter);
    Ok((dispatcher, settings))
  }

  /// Extracts `(dispatcher_id, SnapshotStoreSettings)` from a resolved snapshot store plugin
  /// section.
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceConfigError`] when any setting has an invalid type or out-of-range value.
  pub fn snapshot_store_settings_from_section(
    section: &Config,
  ) -> Result<(String, SnapshotStoreSettings), PersistenceConfigError> {
    let dispatcher = map_dispatcher_id(&section.get_string("plugin-dispatcher")?);
    let breaker = read_circuit_breaker(section)?;
    let snapshot_is_optional = section.get_bool("snapshot-is-optional")?;
    let only_one_snapshot = section.get_bool("only-one-snapshot")?;
    let settings = SnapshotStoreSettings::new()
      .with_circuit_breaker(breaker)
      .with_snapshot_is_optional(snapshot_is_optional)
      .with_only_one_snapshot(only_one_snapshot);
    Ok((dispatcher, settings))
  }

  /// Resolves a journal plugin section (including fallback and optional runtime config) and builds
  /// [`PluginSettings`] wrapping the actor factory `create`.
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceConfigError`] when `plugin_path` is missing or invalid.
  pub fn journal_plugin_settings<F>(
    system_config: &Config,
    plugin_path: &str,
    runtime_config: Option<&Config>,
    create: F,
  ) -> Result<PluginSettings, PersistenceConfigError>
  where
    F: Fn(&PluginSettings, &str) -> Result<Props, ExtensionError> + Send + Sync + 'static,
  {
    let section = Self::resolve_journal_section(system_config, plugin_path, runtime_config)?;
    let (dispatcher, journal) = Self::journal_settings_from_section(&section)?;
    Ok(PluginSettings::new(create).with_dispatcher(&dispatcher).with_journal(journal))
  }

  /// Resolves a snapshot store plugin section (including fallback and optional runtime config) and
  /// builds [`PluginSettings`] wrapping the actor factory `create`.
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceConfigError`] when `plugin_path` is missing or invalid.
  pub fn snapshot_store_plugin_settings<F>(
    system_config: &Config,
    plugin_path: &str,
    runtime_config: Option<&Config>,
    create: F,
  ) -> Result<PluginSettings, PersistenceConfigError>
  where
    F: Fn(&PluginSettings, &str) -> Result<Props, ExtensionError> + Send + Sync + 'static,
  {
    let section = Self::resolve_snapshot_store_section(system_config, plugin_path, runtime_config)?;
    let (dispatcher, snapshot_store) = Self::snapshot_store_settings_from_section(&section)?;
    Ok(PluginSettings::new(create).with_dispatcher(&dispatcher).with_snapshot_store(snapshot_store))
  }

  fn resolve_plugin_section(
    system_config: &Config,
    plugin_path: &str,
    fallback_path: &str,
    plugin_type: &'static str,
    runtime_config: Option<&Config>,
  ) -> Result<Config, PersistenceConfigError> {
    if plugin_path.is_empty() {
      return Err(PersistenceConfigError::PluginNotFound { plugin_type, plugin_path: String::new() });
    }
    let layered = match runtime_config {
      | Some(overrides) => overrides.with_fallback(system_config),
      | None => system_config.clone(),
    };
    let merged = Self::merge_with_reference(&layered)?;
    if !merged.has_path(plugin_path)? {
      return Err(PersistenceConfigError::PluginNotFound { plugin_type, plugin_path: plugin_path.to_string() });
    }
    let section = merged.get_config(plugin_path)?;
    let fallback = merged.get_config(fallback_path)?;
    Ok(section.with_fallback(&fallback).resolve()?)
  }
}

fn map_dispatcher_id(raw: &str) -> String {
  if raw.is_empty() || raw == PluginConfigResolver::DEFAULT_DISPATCHER_CONFIG_VALUE {
    DEFAULT_DISPATCHER_ID.to_string()
  } else {
    raw.to_string()
  }
}

fn read_circuit_breaker(section: &Config) -> Result<CircuitBreakerSettings, PersistenceConfigError> {
  let max_failures = read_non_negative_u32(section, "circuit-breaker.max-failures")?;
  let call_timeout = section.get_duration("circuit-breaker.call-timeout")?;
  let reset_timeout = section.get_duration("circuit-breaker.reset-timeout")?;
  Ok(CircuitBreakerSettings::new(max_failures, call_timeout, reset_timeout))
}

fn read_replay_filter(section: &Config) -> Result<ReplayFilterSettings, PersistenceConfigError> {
  let mode_str = section.get_string("replay-filter.mode")?;
  let mode = match mode_str.as_str() {
    | "repair-by-discard-old" => ReplayFilterMode::RepairByDiscardOld,
    | "fail" => ReplayFilterMode::Fail,
    | "warn" => ReplayFilterMode::Warn,
    | "off" => ReplayFilterMode::Off,
    | other => {
      return Err(PersistenceConfigError::InvalidSetting {
        path: "replay-filter.mode".to_string(),
        reason: format!("unknown replay filter mode [{other}]"),
      });
    },
  };
  let window_size = read_non_negative_usize(section, "replay-filter.window-size")?;
  let max_old_writers = read_non_negative_usize(section, "replay-filter.max-old-writers")?;
  let debug = section.get_bool("replay-filter.debug")?;
  Ok(
    ReplayFilterSettings::new()
      .with_mode(mode)
      .with_window_size(window_size)
      .with_max_old_writers(max_old_writers)
      .with_debug(debug),
  )
}

fn read_non_negative_u32(config: &Config, path: &str) -> Result<u32, PersistenceConfigError> {
  let raw = config.get_long(path)?;
  u32::try_from(raw).map_err(|_| PersistenceConfigError::InvalidSetting {
    path: path.to_string(),
    reason: format!("must be a non-negative 32-bit integer, got {raw}"),
  })
}

pub(super) fn read_non_negative_usize(config: &Config, path: &str) -> Result<usize, PersistenceConfigError> {
  let raw = config.get_long(path)?;
  usize::try_from(raw).map_err(|_| PersistenceConfigError::InvalidSetting {
    path: path.to_string(),
    reason: format!("must be a non-negative integer, got {raw}"),
  })
}

pub(super) fn read_non_negative_u64(config: &Config, path: &str) -> Result<u64, PersistenceConfigError> {
  let raw = config.get_long(path)?;
  u64::try_from(raw).map_err(|_| PersistenceConfigError::InvalidSetting {
    path: path.to_string(),
    reason: format!("must be a non-negative integer, got {raw}"),
  })
}
