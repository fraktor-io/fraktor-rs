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

//! Whether a lookup by plugin id ends at a configured plugin.

#[cfg(test)]
#[path = "plugin_selection_test.rs"]
mod tests;

/// The outcome of a lookup, before the plugin is created
/// (`DurableStateStoreRegistry.scala:64-78`, `Persistence.scala:188-199`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PluginSelection {
  /// The path has a configuration.
  Configured,
  /// The default was asked for, and none is defined.
  DefaultNotDefined,
  /// The path has no configuration that counts.
  NotConfigured,
}

impl PluginSelection {
  /// Decides about one path, which is that of the default plugin when `asks_default` is set.
  ///
  /// The system has to configure its default plugin itself. A caller can only bring the configuration
  /// of a plugin that it names.
  #[must_use]
  pub const fn of(
    asks_default: bool,
    default_is_defined: bool,
    in_system_config: bool,
    in_lookup_config: bool,
  ) -> Self {
    if asks_default && !default_is_defined {
      return Self::DefaultNotDefined;
    }
    if in_system_config || (in_lookup_config && !asks_default) {
      Self::Configured
    } else {
      Self::NotConfigured
    }
  }
}
