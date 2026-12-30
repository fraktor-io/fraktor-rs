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

//! The durable state stores of one actor system.

use alloc::{
  borrow::ToOwned,
  collections::BTreeMap,
  string::{String, ToString},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::WeakActorSystem,
    extension::{Extension, ExtensionError},
    logging::{LogLevel, LogPublisher},
  },
  sync::Arc,
};
use fraktor_persistence_domain::PluginSelection;

use super::{
  durable_state_store_extension_id::DurableStateStoreExtensionId, plugin_log::publisher,
  DurableStateStoreRegistryExtension, DurableStateStoreSettings, PersistenceSetup, PluginLookupError,
};
use crate::durable_state::DurableStateStore;

/// Finds the durable state stores of an actor system by the path of their configuration.
///
/// Mirrors the class `DurableStateStoreRegistry` (`DurableStateStoreRegistry.scala:57-133`). The first
/// lookup of a path creates its store. Every later one gets the same store, also when it brings
/// another configuration, or the failure of that creation.
pub struct DurableStateStoreRegistry {
  system: WeakActorSystem,
  default_plugin: String,
  stores: BTreeMap<String, DurableStateStoreSettings>,
  log: Option<LogPublisher>,
}

impl Extension for DurableStateStoreRegistry {}

impl DurableStateStoreRegistry {
  /// Returns the extension of `system` and creates it for the first caller.
  ///
  /// # Errors
  ///
  /// Fails when the system cannot register the extension.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn get(system: &WeakActorSystem) -> Result<Arc<Self>, ExtensionError> {
    system.register_extension_with(&DurableStateStoreRegistryExtension, |system| Ok(Self::create(system)))
  }

  pub(super) fn create(system: &WeakActorSystem) -> Self {
    let setup = system.read_setup(|setup| setup.get::<PersistenceSetup>().cloned()).flatten().unwrap_or_default();
    Self {
      system: system.clone(),
      default_plugin: setup.settings.state_plugin().to_string(),
      stores: setup.durable_state_stores,
      log: publisher(system, "PersistencePlugin"),
    }
  }

  /// Returns the store at `plugin_id`, or the default store when the id is empty
  /// (`DurableStateStoreRegistry.scala:94-96`).
  ///
  /// # Errors
  ///
  /// Fails when the store is not configured or cannot be created.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn durable_state_store_for(&self, plugin_id: &str) -> Result<Arc<DurableStateStore>, PluginLookupError> {
    self.durable_state_store_for_with_config(plugin_id, None)
  }

  /// Does what [`durable_state_store_for`](Self::durable_state_store_for) does, with settings given at
  /// runtime that go before those of the system (`DurableStateStoreRegistry.scala:105-107`).
  ///
  /// The default store has to be in the [`PersistenceSetup`] all the same.
  ///
  /// # Errors
  ///
  /// Fails as [`durable_state_store_for`](Self::durable_state_store_for) does.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn durable_state_store_for_with_config(
    &self,
    plugin_id: &str,
    plugin_config: Option<&DurableStateStoreSettings>,
  ) -> Result<Arc<DurableStateStore>, PluginLookupError> {
    let asks_default = plugin_id.is_empty();
    let config_path = if asks_default { &self.default_plugin } else { plugin_id };
    let of_system = self.stores.get(config_path);
    let selection =
      PluginSelection::of(asks_default, !self.default_plugin.is_empty(), of_system.is_some(), plugin_config.is_some());
    match (selection, plugin_config.or(of_system)) {
      | (PluginSelection::Configured, Some(settings)) => Ok(self.store(config_path, settings)?),
      | (PluginSelection::DefaultNotDefined, _) => Err(PluginLookupError::DefaultDurableStateStoreNotConfigured),
      | (PluginSelection::Configured | PluginSelection::NotConfigured, _) => {
        Err(PluginLookupError::ConfigurationNotFound {
          plugin_type: "DurableStateStore",
          config_path: config_path.to_owned(),
        })
      },
    }
  }

  fn store(
    &self,
    config_path: &str,
    settings: &DurableStateStoreSettings,
  ) -> Result<Arc<DurableStateStore>, ExtensionError> {
    let id = DurableStateStoreExtensionId::new(config_path, settings);
    self.system.register_extension_with(&id, |system| {
      if let Some(log) = &self.log {
        log.log(LogLevel::Debug, "Create plugin: {} {}", &[config_path, settings.factory_name()]);
      }
      id.create(system)
    })
  }
}
