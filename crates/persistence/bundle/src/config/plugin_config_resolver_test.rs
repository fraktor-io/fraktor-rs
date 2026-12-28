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

//! Unit tests for `fraktor.persistence.*` HOCON resolution, fallback merging, and
//! `explicitSetupWins` precedence (#1029, #2800).

use core::time::Duration;

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::{
  dispatch::DEFAULT_DISPATCHER_ID, pattern::circuit_breaker::config::CircuitBreakerSettings,
};
use fraktor_config_kernel::Config;
use fraktor_persistence_kernel::{
  classic::{AtLeastOnceDeliveryConfig, InternalStashOverflowStrategy},
  extension::PersistenceSetup,
  replay::ReplayFilterMode,
};

use super::PluginConfigResolver;
use crate::{
  config::{PersistenceConfigError, PersistenceSetupConfigExt, PersistenceSetupOverrides},
  REFERENCE_CONF,
};

#[test]
fn reference_conf_parses_with_pekko_defaults_under_fraktor_root() {
  let reference = PluginConfigResolver::reference_config().expect("parse REFERENCE_CONF");
  assert!(reference.has_path("fraktor.persistence").expect("path check"));
  assert!(!reference.has_path("pekko.persistence").expect("no pekko alias"));
  assert!(REFERENCE_CONF.contains("fraktor.persistence"));

  let setup = PersistenceSetup::from_config(&Config::empty()).expect("defaults");
  assert_eq!(setup.max_concurrent_recoveries(), 50);
  assert!(matches!(
    setup.default_internal_stash_overflow_strategy(),
    InternalStashOverflowStrategy::ThrowOverflowException
  ));
  assert_eq!(setup.default_journal(), "");
  assert_eq!(setup.default_snapshot_store(), "");
  assert!(setup.auto_start_journals().is_empty());
  assert!(setup.auto_start_snapshot_stores().is_empty());
  assert!(!setup.settings().publish_plugin_commands());
  assert_eq!(setup.settings().at_least_once_delivery(), AtLeastOnceDeliveryConfig::new());
  assert_eq!(setup.settings().state_plugin(), "");
  assert_eq!(setup.settings().state_recovery_timeout(), Duration::from_secs(30));
}

#[test]
fn explicit_setup_wins_over_application_config_and_reference() {
  let app = Config::parse_str(
    r#"
    fraktor.persistence {
      max-concurrent-recoveries = 12
      internal-stash-overflow-strategy = "discard-to-dead-letter"
      journal.plugin = "app.journal"
      journal.auto-start-journals = ["app.journal"]
      snapshot-store.plugin = "app.snapshot"
      snapshot-store.auto-start-snapshot-stores = ["app.snapshot"]
      publish-plugin-commands = true
      at-least-once-delivery {
        redeliver-interval = 2s
        redelivery-burst-limit = 400
        warn-after-number-of-unconfirmed-attempts = 3
        max-unconfirmed-messages = 900
      }
      state.plugin = "app.state"
      state-plugin-fallback.recovery-timeout = 15s
    }
    "#,
  )
  .expect("parse app config");

  let from_app = PersistenceSetup::from_config(&app).expect("from_config");
  assert_eq!(from_app.max_concurrent_recoveries(), 12);
  assert!(matches!(
    from_app.default_internal_stash_overflow_strategy(),
    InternalStashOverflowStrategy::DiscardToDeadLetter
  ));
  assert_eq!(from_app.default_journal(), "app.journal");
  assert_eq!(from_app.default_snapshot_store(), "app.snapshot");
  assert_eq!(from_app.auto_start_journals(), &["app.journal"]);
  assert_eq!(from_app.auto_start_snapshot_stores(), &["app.snapshot"]);
  assert!(from_app.settings().publish_plugin_commands());
  assert_eq!(from_app.settings().at_least_once_delivery().redeliver_interval, Duration::from_secs(2));
  assert_eq!(from_app.settings().state_plugin(), "app.state");
  assert_eq!(from_app.settings().state_recovery_timeout(), Duration::from_secs(15));

  // Explicit setup overrides win over app config (explicitSetupWins).
  let overrides = PersistenceSetupOverrides::new()
    .with_max_concurrent_recoveries(7)
    .with_default_journal("explicit.journal")
    .with_default_snapshot_store("explicit.snapshot")
    .with_publish_plugin_commands(false)
    .with_state_recovery_timeout(Duration::from_secs(5));
  let merged = PersistenceSetup::from_config_with_overrides(&app, &overrides).expect("overrides");
  assert_eq!(merged.max_concurrent_recoveries(), 7);
  assert_eq!(merged.default_journal(), "explicit.journal");
  assert_eq!(merged.default_snapshot_store(), "explicit.snapshot");
  assert!(!merged.settings().publish_plugin_commands());
  assert_eq!(merged.settings().state_recovery_timeout(), Duration::from_secs(5));
  // Non-overridden keys still come from app config.
  assert_eq!(merged.settings().state_plugin(), "app.state");
  assert_eq!(merged.settings().at_least_once_delivery().redelivery_burst_limit, 400);

  // For every combination of the layers, the setup wins over the application, and that over
  // REFERENCE_CONF.
  let (no_app, no_overrides) = (Config::empty(), PersistenceSetupOverrides::new());
  for (config, overrides, recoveries, journal, timeout) in [
    (&no_app, &no_overrides, 50, "", 30),
    (&app, &no_overrides, 12, "app.journal", 15),
    (&no_app, &overrides, 7, "explicit.journal", 5),
    (&app, &overrides, 7, "explicit.journal", 5),
  ] {
    let setup = PersistenceSetup::from_config_with_overrides(config, overrides).expect("setup");
    assert_eq!(setup.max_concurrent_recoveries(), recoveries);
    assert_eq!(setup.default_journal(), journal);
    assert_eq!(setup.settings().state_recovery_timeout(), Duration::from_secs(timeout));
  }
}

#[test]
fn journal_and_snapshot_plugin_fallback_and_runtime_override_resolve() {
  let system = Config::parse_str(
    r#"
    my.journal {
      replay-batch-size = 250
      circuit-breaker.max-failures = 4
      replay-filter.mode = "warn"
    }
    my.snapshot {
      snapshot-is-optional = true
      plugin-dispatcher = "custom-snap-dispatcher"
    }
    "#,
  )
  .expect("parse system");

  let journal_section = PluginConfigResolver::resolve_journal_section(&system, "my.journal", None).expect("journal");
  let (dispatcher, journal) = PluginConfigResolver::journal_settings_from_section(&journal_section).expect("settings");
  assert_eq!(dispatcher, DEFAULT_DISPATCHER_ID);
  assert_eq!(journal.replay_batch_size(), 250);
  assert_eq!(journal.circuit_breaker().max_failures(), 4);
  assert_eq!(journal.circuit_breaker().call_timeout(), Duration::from_secs(10));
  assert_eq!(journal.replay_filter().mode(), ReplayFilterMode::Warn);
  assert_eq!(journal.replay_filter().window_size(), 100);
  assert!(journal.write_response_global_order());

  // Runtime override takes precedence over system config while still inheriting plugin fallback.
  let runtime = Config::parse_str(
    r#"
    my.journal {
      recovery-event-timeout = 4s
      write-response-global-order = off
    }
    "#,
  )
  .expect("parse runtime");
  let runtime_section =
    PluginConfigResolver::resolve_journal_section(&system, "my.journal", Some(&runtime)).expect("runtime journal");
  let (_, runtime_journal) =
    PluginConfigResolver::journal_settings_from_section(&runtime_section).expect("runtime settings");
  assert_eq!(runtime_journal.recovery_event_timeout(), Duration::from_secs(4));
  assert!(!runtime_journal.write_response_global_order());
  assert_eq!(runtime_journal.replay_batch_size(), 250);
  assert_eq!(runtime_journal.circuit_breaker().reset_timeout(), Duration::from_secs(30));

  let snap_section =
    PluginConfigResolver::resolve_snapshot_store_section(&system, "my.snapshot", None).expect("snapshot");
  let (snap_dispatcher, snap) =
    PluginConfigResolver::snapshot_store_settings_from_section(&snap_section).expect("snap settings");
  assert_eq!(snap_dispatcher, "custom-snap-dispatcher");
  assert!(snap.snapshot_is_optional());
  assert!(!snap.only_one_snapshot());
  assert_eq!(snap.circuit_breaker().max_failures(), 5);
}

// `reference.conf:129-133,190-194`, read as in `AsyncWriteJournal.scala:46-52` and `SnapshotStore.scala:34-41`.
#[test]
fn circuit_breaker_settings_have_the_pekko_defaults_and_each_key_can_be_replaced() {
  let seconds = Duration::from_secs;
  let breaker = |failures, call, reset| CircuitBreakerSettings::new(failures, seconds(call), seconds(reset));
  for (keys, journal, store) in [
    ("", breaker(10, 10, 30), breaker(5, 20, 60)),
    ("circuit-breaker.max-failures = 2", breaker(2, 10, 30), breaker(2, 20, 60)),
    ("circuit-breaker.call-timeout = 3s", breaker(10, 3, 30), breaker(5, 3, 60)),
    ("circuit-breaker.reset-timeout = 7s", breaker(10, 10, 7), breaker(5, 20, 7)),
  ] {
    let system = Config::parse_str(&format!("my.plugin {{ class = \"p\"\n {keys} }}")).expect("parse system");
    let section = PluginConfigResolver::resolve_journal_section(&system, "my.plugin", None).expect("journal");
    let (_, settings) = PluginConfigResolver::journal_settings_from_section(&section).expect("journal settings");
    assert_eq!(settings.circuit_breaker(), journal, "journal with `{keys}`");
    let section = PluginConfigResolver::resolve_snapshot_store_section(&system, "my.plugin", None).expect("store");
    let (_, settings) = PluginConfigResolver::snapshot_store_settings_from_section(&section).expect("store settings");
    assert_eq!(settings.circuit_breaker(), store, "snapshot store with `{keys}`");
  }
}

#[test]
fn invalid_or_missing_plugin_config_returns_typed_error() {
  let empty = Config::empty();
  for path in ["", "missing.journal"] {
    let not_found = |plugin_type| PersistenceConfigError::PluginNotFound { plugin_type, plugin_path: path.to_string() };
    assert_eq!(PluginConfigResolver::resolve_journal_section(&empty, path, None), Err(not_found("Journal")));
  }

  let bad_mode = Config::parse_str(r#"bad.journal { replay-filter.mode = "nonsense" }"#).expect("parse");
  let section = PluginConfigResolver::resolve_journal_section(&bad_mode, "bad.journal", None).expect("resolve");
  assert!(matches!(
    PluginConfigResolver::journal_settings_from_section(&section),
    Err(PersistenceConfigError::InvalidSetting { .. })
  ));

  for strategy in ["bogus", "discard"] {
    let text = format!(r#"fraktor.persistence.internal-stash-overflow-strategy = "{strategy}""#);
    let config = Config::parse_str(&text).expect("parse");
    assert!(
      matches!(PersistenceSetup::from_config(&config), Err(PersistenceConfigError::InvalidSetting { .. })),
      "{strategy}"
    );
  }
}
