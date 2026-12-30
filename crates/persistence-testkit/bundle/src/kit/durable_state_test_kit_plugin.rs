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

//! In-memory durable state store plugin
//! (`PersistenceTestKitDurableStateStorePlugin`, `PersistenceTestKitPlugin.scala:189-198`).

use fraktor_persistence_kernel::extension::{DurableStateStoreSettings, PersistenceSetup};

use crate::memory::InMemoryDurableStateStore;

/// Builder that registers an [`InMemoryDurableStateStore`] as a durable state store plugin.
///
/// The caller keeps the store, and can look into it, clear it, and let it fail.
#[derive(Clone, Copy, Debug, Default)]
pub struct DurableStateTestKitPlugin;

impl DurableStateTestKitPlugin {
  /// Default durable state store plugin configuration path
  /// (`PersistenceTestKitDurableStateStorePlugin.PluginId`).
  pub const PLUGIN_ID: &str = "fraktor.persistence.testkit.state";

  /// Builds the settings of a plugin that uses `store`.
  #[must_use]
  pub fn plugin_settings(store: &InMemoryDurableStateStore) -> DurableStateStoreSettings {
    let store = store.clone();
    DurableStateStoreSettings::new(move |_, _| Ok(store.clone()))
  }

  /// Builds a [`PersistenceSetup`] with `store` at [`PLUGIN_ID`](Self::PLUGIN_ID) as the default
  /// durable state store.
  #[must_use]
  pub fn persistence_setup(store: &InMemoryDurableStateStore) -> PersistenceSetup {
    PersistenceSetup::new()
      .with_durable_state_store(Self::PLUGIN_ID, Self::plugin_settings(store))
      .with_default_state_store(Self::PLUGIN_ID)
  }
}
