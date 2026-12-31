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

//! Extension trait mapping HOCON `fraktor.persistence.*` into [`PersistenceSetup`] (#1029).

use alloc::{
  format,
  string::{String, ToString},
};

use fraktor_config_kernel::{Config, ConfigError};
use fraktor_persistence_kernel::{
  classic::{AtLeastOnceDeliveryConfig, InternalStashOverflowStrategy},
  extension::{PersistenceSetup, PluginSettings},
  journal::inmem::{InmemJournal, InmemJournalSettings},
};

use super::{
  plugin_config_resolver::{read_non_negative_u64, read_non_negative_usize},
  PersistenceConfigError, PersistenceSetupOverrides, PluginConfigResolver,
};

/// The section of the in-memory journal (`reference.conf:262`). [`InmemJournal::PLUGIN_ID`] gets the same settings.
const INMEM_JOURNAL_PATH: &str = "fraktor.persistence.journal.inmem";

/// Maps a parsed HOCON [`Config`] under `fraktor.persistence.*` into [`PersistenceSetup`].
///
/// The persistence kernel never sees a [`Config`]; this facade applies [`crate::REFERENCE_CONF`]
/// as fallback and keeps explicit [`PersistenceSetupOverrides`] at highest precedence
/// (`explicitSetupWins`, #1029).
pub trait PersistenceSetupConfigExt: Sized {
  /// Builds a [`PersistenceSetup`] from `config` layered over [`crate::REFERENCE_CONF`].
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceConfigError`] when `config` fails resolution or contains invalid
  /// `fraktor.persistence.*` values.
  fn from_config(config: &Config) -> Result<Self, PersistenceConfigError>;

  /// Builds a [`PersistenceSetup`] from `config` layered over [`crate::REFERENCE_CONF`], keeping
  /// every explicit field in `overrides` highest (`explicitSetupWins`).
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceConfigError`] when `config` fails resolution or contains invalid
  /// `fraktor.persistence.*` values.
  fn from_config_with_overrides(
    config: &Config,
    overrides: &PersistenceSetupOverrides,
  ) -> Result<Self, PersistenceConfigError>;
}

impl PersistenceSetupConfigExt for PersistenceSetup {
  fn from_config(config: &Config) -> Result<Self, PersistenceConfigError> {
    Self::from_config_with_overrides(config, &PersistenceSetupOverrides::new())
  }

  fn from_config_with_overrides(
    config: &Config,
    overrides: &PersistenceSetupOverrides,
  ) -> Result<Self, PersistenceConfigError> {
    let merged = PluginConfigResolver::merge_with_reference(config)?;
    let section = merged.get_config("fraktor.persistence")?;

    let max_concurrent_recoveries = match overrides.max_concurrent_recoveries {
      | Some(explicit) => explicit,
      | None => read_non_negative_usize(&section, "max-concurrent-recoveries")?,
    };
    let stash_strategy = match &overrides.default_internal_stash_overflow_strategy.0 {
      | Some(explicit) => explicit.clone(),
      | None => parse_stash_overflow_strategy(&section.get_string("internal-stash-overflow-strategy")?)?,
    };
    let journal = match &overrides.journal {
      | Some(explicit) => explicit.clone(),
      | None => section.get_string("journal.plugin")?,
    };
    let snapshot_store = match &overrides.snapshot_store {
      | Some(explicit) => explicit.clone(),
      | None => section.get_string("snapshot-store.plugin")?,
    };
    let auto_start_journals = match &overrides.auto_start_journals {
      | Some(explicit) => explicit.clone(),
      | None => section.get_string_list("journal.auto-start-journals")?,
    };
    let auto_start_snapshot_stores = match &overrides.auto_start_snapshot_stores {
      | Some(explicit) => explicit.clone(),
      | None => section.get_string_list("snapshot-store.auto-start-snapshot-stores")?,
    };
    let publish_plugin_commands = match overrides.publish_plugin_commands {
      | Some(explicit) => explicit,
      | None => match section.get_bool("publish-plugin-commands") {
        | Ok(value) => value,
        | Err(ConfigError::Missing { .. }) => false,
        | Err(err) => return Err(err.into()),
      },
    };
    let at_least_once_delivery = match overrides.at_least_once_delivery {
      | Some(explicit) => explicit,
      | None => read_at_least_once_delivery(&section)?,
    };
    let state_plugin = match &overrides.state_plugin {
      | Some(explicit) => explicit.clone(),
      | None => section.get_string("state.plugin")?,
    };
    let state_recovery_timeout = match overrides.state_recovery_timeout {
      | Some(explicit) => explicit,
      | None => section.get_duration("state-plugin-fallback.recovery-timeout")?,
    };

    let inmem_journal = read_inmem_journal(&merged)?;

    let mut setup = Self::new()
      .with_max_concurrent_recoveries(max_concurrent_recoveries)
      .with_default_internal_stash_overflow_strategy(stash_strategy)
      .with_default_journal(&journal)
      .with_default_snapshot_store(&snapshot_store)
      .with_auto_start_journals(auto_start_journals.iter().map(String::as_str))
      .with_auto_start_snapshot_stores(auto_start_snapshot_stores.iter().map(String::as_str))
      .with_publish_plugin_commands(publish_plugin_commands)
      .with_at_least_once_delivery(at_least_once_delivery)
      .with_default_state_store(&state_plugin)
      .with_state_recovery_timeout(state_recovery_timeout)
      .with_plugin(InmemJournal::PLUGIN_ID, inmem_journal.clone())
      .with_plugin(INMEM_JOURNAL_PATH, inmem_journal);

    for (path, settings) in &overrides.plugins {
      setup = setup.with_plugin(path, settings.clone());
    }
    for (path, settings) in &overrides.durable_state_stores {
      setup = setup.with_durable_state_store(path, settings.clone());
    }
    Ok(setup)
  }
}

fn parse_stash_overflow_strategy(raw: &str) -> Result<InternalStashOverflowStrategy, PersistenceConfigError> {
  match raw {
    | "throw-overflow-error" => Ok(InternalStashOverflowStrategy::ThrowOverflowException),
    | "discard-to-dead-letter" => Ok(InternalStashOverflowStrategy::DiscardToDeadLetter),
    | other => Err(PersistenceConfigError::InvalidSetting {
      path: "fraktor.persistence.internal-stash-overflow-strategy".to_string(),
      reason: format!("unknown stash overflow strategy [{other}]"),
    }),
  }
}

fn read_inmem_journal(merged: &Config) -> Result<PluginSettings, PersistenceConfigError> {
  let section = merged.get_config(INMEM_JOURNAL_PATH)?;
  let settings = InmemJournalSettings::new()
    .with_test_serialization(section.get_bool("test-serialization")?)
    .with_delay_writes(section.get_duration("delay-writes")?);
  PluginConfigResolver::journal_plugin_settings(merged, INMEM_JOURNAL_PATH, None, move |_, _| {
    Ok(InmemJournal::props(settings))
  })
}

fn read_at_least_once_delivery(section: &Config) -> Result<AtLeastOnceDeliveryConfig, PersistenceConfigError> {
  let redeliver_interval = section.get_duration("at-least-once-delivery.redeliver-interval")?;
  let redelivery_burst_limit = read_non_negative_u64(section, "at-least-once-delivery.redelivery-burst-limit")?;
  let warn_after_number_of_unconfirmed_attempts =
    read_non_negative_u64(section, "at-least-once-delivery.warn-after-number-of-unconfirmed-attempts")?;
  let max_unconfirmed_messages = read_non_negative_u64(section, "at-least-once-delivery.max-unconfirmed-messages")?;
  Ok(AtLeastOnceDeliveryConfig {
    redeliver_interval,
    redelivery_burst_limit,
    warn_after_number_of_unconfirmed_attempts,
    max_unconfirmed_messages,
  })
}
