// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Actor-backed in-memory journal plugin for [`PersistenceTestKit`](super::PersistenceTestKit)
//! (`PersistenceTestKitPlugin.scala:30-124`).

use fraktor_actor_kernel::kernel::serialization::SerializationExtension;
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::{AsyncWriteJournal, JournalSettings},
};

use super::{
  event_storage::{InMemStorageExtension, TestKitJournalPort},
  SnapshotTestKitPlugin,
};

/// Builder wiring the actor-backed testkit journal plugin into [`PersistenceSetup`]
/// (`PersistenceTestKitPlugin`, `PersistenceTestKitPlugin.scala:30-124`).
#[derive(Clone, Copy, Debug, Default)]
pub struct PersistenceTestKitPlugin;

impl PersistenceTestKitPlugin {
  /// Default plugin configuration path (`PersistenceTestKitPlugin.PluginId`).
  pub const PLUGIN_ID: &str = "fraktor.persistence.testkit.journal";

  /// Builds [`PluginSettings`] spawning an [`AsyncWriteJournal`] actor connected to the actor
  /// system's in-memory event storage for its configured plugin path.
  #[must_use]
  pub fn plugin_settings() -> PluginSettings {
    Self::plugin_settings_with_journal(JournalSettings::new())
  }

  /// Builds [`PluginSettings`] with custom [`JournalSettings`].
  #[must_use]
  pub fn plugin_settings_with_journal(journal: JournalSettings) -> PluginSettings {
    PluginSettings::new(|_, config_path| {
      let path = config_path.to_owned();
      Ok(AsyncWriteJournal::props_with_context(move |context| {
        let system = context.system();
        let serialization = system.extension(&SerializationExtension)?;
        let ext = InMemStorageExtension::get(&system)?;
        let storage = ext.storage_for(&path);
        Ok(TestKitJournalPort::new(storage, serialization))
      }))
    })
    .with_journal(journal)
  }

  /// Builds a [`PersistenceSetup`] registering [`PersistenceTestKitPlugin`] as default journal
  /// and [`SnapshotTestKitPlugin`] as default snapshot store.
  #[must_use]
  pub fn persistence_setup() -> PersistenceSetup {
    PersistenceSetup::new()
      .with_plugin(Self::PLUGIN_ID, Self::plugin_settings())
      .with_default_journal(Self::PLUGIN_ID)
      .with_plugin(SnapshotTestKitPlugin::PLUGIN_ID, SnapshotTestKitPlugin::plugin_settings())
      .with_default_snapshot_store(SnapshotTestKitPlugin::PLUGIN_ID)
  }
}
