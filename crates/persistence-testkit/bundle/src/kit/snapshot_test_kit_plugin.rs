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

//! Actor-backed in-memory snapshot store plugin for [`SnapshotTestKit`](super::SnapshotTestKit)
//! (`PersistenceTestKitSnapshotPlugin`, `PersistenceTestKitPlugin.scala:132-186`).

use fraktor_actor_kernel::kernel::serialization::SerializationExtension;
use fraktor_persistence_kernel::{
  extension::PluginSettings,
  snapshot::{SnapshotStore, SnapshotStoreSettings},
};

use super::store_emulator::{SnapshotStorageEmulatorExtension, TestKitSnapshotPort};

/// Builder wiring the actor-backed testkit snapshot store plugin into `PersistenceSetup`
/// (`PersistenceTestKitSnapshotPlugin`, `PersistenceTestKitPlugin.scala:132-186`).
#[derive(Clone, Copy, Debug, Default)]
pub struct SnapshotTestKitPlugin;

impl SnapshotTestKitPlugin {
  /// Default snapshot store plugin configuration path
  /// (`PersistenceTestKitSnapshotPlugin.PluginId`).
  pub const PLUGIN_ID: &str = "fraktor.persistence.testkit.snapshot-store";

  /// Builds [`PluginSettings`] spawning a [`SnapshotStore`] actor connected to the actor
  /// system's in-memory snapshot storage for its configured plugin path.
  #[must_use]
  pub fn plugin_settings() -> PluginSettings {
    Self::plugin_settings_with_store(SnapshotStoreSettings::new())
  }

  /// Builds [`PluginSettings`] with custom [`SnapshotStoreSettings`].
  #[must_use]
  pub fn plugin_settings_with_store(store: SnapshotStoreSettings) -> PluginSettings {
    PluginSettings::new(|_, config_path| {
      let path = config_path.to_owned();
      Ok(SnapshotStore::props_with_context(move |context| {
        let system = context.system();
        let serialization = system.extension(&SerializationExtension)?;
        let ext = SnapshotStorageEmulatorExtension::get(&system)?;
        let storage = ext.storage_for(&path);
        Ok(TestKitSnapshotPort::new(storage, serialization))
      }))
    })
    .with_snapshot_store(store)
  }
}
