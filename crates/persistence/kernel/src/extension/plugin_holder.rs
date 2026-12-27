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

//! A plugin that somebody has asked for.

use alloc::string::ToString;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::WeakActorSystem,
    extension::{Extension, ExtensionError},
  },
  sync::Arc,
};

use crate::adapter::EventAdapters;

use super::{
  lazy_value::LazyValue,
  termination_drain::{PluginRegistry, PluginStart},
  PluginSettings,
};

/// The event adapters of a plugin, and its actor once somebody needs it.
///
/// Mirrors `Persistence.PluginHolder` (`Persistence.scala:167-172`).
pub(crate) struct PluginHolder {
  settings: PluginSettings,
  adapters: Arc<EventAdapters>,
  actor: LazyValue<Arc<PluginStart>>,
}

impl Extension for PluginHolder {}

impl PluginHolder {
  /// Creates the event adapters, but not the actor.
  pub(super) fn new(system: &WeakActorSystem, settings: &PluginSettings) -> Result<Self, ExtensionError> {
    let adapters = Arc::new(EventAdapters::new(system, settings.event_adapters())?);
    Ok(Self { settings: settings.clone(), adapters, actor: LazyValue::new() })
  }

  pub(crate) const fn settings(&self) -> &PluginSettings {
    &self.settings
  }

  pub(crate) fn adapters(&self) -> Arc<EventAdapters> {
    Arc::clone(&self.adapters)
  }

  /// Returns the actor of the plugin, which the first caller starts below
  /// `/system` under the name `config_path`.
  /// `starting` gets the name of the factory before that.
  pub(super) fn actor(
    &self,
    system: &WeakActorSystem,
    registry: &PluginRegistry,
    config_path: &str,
    starting: impl FnOnce(&str),
  ) -> Result<Arc<PluginStart>, ExtensionError> {
    self.actor.get_or_create(|| {
      if registry.closed() {
        return Err(ExtensionError::new("PluginShutdown", "plugin admission closed"));
      }
      starting(self.settings.factory_name());
      let props = self.settings.props(system, config_path)?;
      let actor = system
        .system_actor_of(props, config_path)
        .map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))?;
      // The constructor also looks up this holder. Publish the slot and the
      // reference together so neither it nor a sender can outrun registration.
      registry.register(actor.clone()).inspect_err(|_| system.stop(&actor))
    })
  }
}
