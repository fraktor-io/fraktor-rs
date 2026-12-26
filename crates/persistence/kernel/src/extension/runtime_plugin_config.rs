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

//! Runtime-supplied plugin settings for a persistent actor (`Persistence.scala:128-153`).

use super::PluginSettings;

/// Additional runtime plugin configuration supplied by a persistent actor when starting
/// (`RuntimePluginConfig`, `Persistence.scala:128-153`, `Eventsourced.scala:76-102`).
///
/// When `None`, the plugin configuration is taken solely from the system's [`PersistenceSetup`].
/// When `Some`, these settings take precedence over the system configuration for the first lookup
/// of the plugin path (`Persistence.scala:387-400,441-450`).
///
/// [`PersistenceSetup`]: super::PersistenceSetup
#[derive(Clone, Debug, Default)]
pub struct RuntimePluginConfig {
  journal: Option<PluginSettings>,
  snapshot: Option<PluginSettings>,
}

impl RuntimePluginConfig {
  /// Creates an empty runtime plugin configuration with no overrides.
  #[must_use]
  pub const fn empty() -> Self {
    Self { journal: None, snapshot: None }
  }

  /// Sets the runtime journal plugin settings (`RuntimePluginConfig.journalPluginConfig`).
  #[must_use]
  pub fn with_journal_plugin_config(mut self, settings: PluginSettings) -> Self {
    self.journal = Some(settings);
    self
  }

  /// Sets the runtime snapshot store plugin settings (`RuntimePluginConfig.snapshotPluginConfig`).
  #[must_use]
  pub fn with_snapshot_plugin_config(mut self, settings: PluginSettings) -> Self {
    self.snapshot = Some(settings);
    self
  }

  /// Returns the optional runtime journal plugin settings.
  #[must_use]
  pub const fn journal_plugin_config(&self) -> Option<&PluginSettings> {
    self.journal.as_ref()
  }

  /// Returns the optional runtime snapshot store plugin settings.
  #[must_use]
  pub const fn snapshot_plugin_config(&self) -> Option<&PluginSettings> {
    self.snapshot.as_ref()
  }

  /// Returns `true` when neither journal nor snapshot store overrides are set.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.journal.is_none() && self.snapshot.is_none()
  }
}
