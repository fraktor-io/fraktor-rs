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

//! The key of one persistence plugin of an actor system.

use alloc::string::{String, ToString};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem,
  extension::{ExtensionError, ExtensionId},
};

use super::{plugin_holder::PluginHolder, PluginSettings};

/// The key under which an actor system keeps the plugin of one path.
///
/// Mirrors `Persistence.PluginHolderExtensionId` (`Persistence.scala:437-451`):
/// the registry of extensions creates the holder once, makes others wait for it
/// meanwhile, and keeps its failure.
pub(super) struct PluginHolderExtensionId {
  config_path: String,
  settings: PluginSettings,
}

impl PluginHolderExtensionId {
  pub(super) fn new(config_path: &str, settings: &PluginSettings) -> Self {
    Self { config_path: config_path.to_string(), settings: settings.clone() }
  }

  pub(super) fn config_path(&self) -> &str {
    &self.config_path
  }

  pub(super) const fn settings(&self) -> &PluginSettings {
    &self.settings
  }
}

impl ExtensionId for PluginHolderExtensionId {
  type Ext = PluginHolder;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<PluginHolder, ExtensionError> {
    PluginHolder::new(&system.downgrade(), &self.settings)
  }

  fn instance_name(&self) -> &str {
    &self.config_path
  }
}
