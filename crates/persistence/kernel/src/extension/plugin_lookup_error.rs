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

//! Error returned when a persistence plugin cannot be looked up
//! (`Persistence.scala:186-199,346-352`).

use alloc::string::{String, ToString};
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;

/// Why [`Persistence`](super::Persistence) or the
/// [`DurableStateStoreRegistry`](super::DurableStateStoreRegistry) cannot find or start a plugin.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PluginLookupError {
  /// The default journal was asked for, and none is configured (`Persistence.scala:196-199`).
  DefaultJournalNotConfigured,
  /// The default durable state store was asked for, and none is configured
  /// (`DurableStateStoreRegistry.scala:66`).
  DefaultDurableStateStoreNotConfigured,
  /// The path of the plugin has no configuration (`Persistence.scala:186-190`).
  ConfigurationNotFound {
    /// The kind of the plugin, `"Journal"`, `"Snapshot store"` or `"DurableStateStore"`.
    plugin_type: &'static str,
    /// The path that was looked up.
    config_path: String,
  },
  /// The actor belongs to no plugin that was looked up (`Persistence.scala:346-352`).
  UnknownPluginActor {
    /// The actor that asked for its plugin.
    actor: String,
  },
  /// The event adapters or the actor of the plugin cannot be created.
  Extension(ExtensionError),
}

impl fmt::Display for PluginLookupError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::DefaultJournalNotConfigured => {
        f.write_str("Default journal plugin is not configured, see 'reference.conf'")
      },
      | Self::DefaultDurableStateStoreNotConfigured => {
        f.write_str("Default DurableStateStore plugin is not configured, see 'reference.conf'")
      },
      | Self::ConfigurationNotFound { plugin_type, config_path } => {
        write!(f, "{plugin_type} plugin [{config_path}] configuration doesn't exist.")
      },
      | Self::UnknownPluginActor { actor } => write!(f, "Unknown plugin actor {actor}"),
      | Self::Extension(error) => fmt::Display::fmt(error, f),
    }
  }
}

impl Error for PluginLookupError {}

impl From<ExtensionError> for PluginLookupError {
  fn from(error: ExtensionError) -> Self {
    Self::Extension(error)
  }
}

/// The extension registry keeps a failure only as an [`ExtensionError`].
impl From<PluginLookupError> for ExtensionError {
  fn from(error: PluginLookupError) -> Self {
    match error {
      | PluginLookupError::Extension(error) => error,
      | other => Self::new("PluginLookupError", other.to_string()),
    }
  }
}
