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

//! Error type for parsing and validating `fraktor.persistence.*` HOCON configuration.

use alloc::string::{String, ToString};
use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

use fraktor_config_kernel::ConfigError;

/// Error returned when reading or validating persistence HOCON configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PersistenceConfigError {
  /// Underlying HOCON parse, resolution, or typed query failure.
  Config(String),
  /// A plugin path was empty or missing from both runtime and system configurations
  /// (`Persistence.scala:186-199`).
  PluginNotFound {
    /// Plugin role label (`"Journal"` or `"Snapshot store"`).
    plugin_type: &'static str,
    /// Configuration path that was looked up.
    plugin_path: String,
  },
  /// A persistence configuration setting held an invalid or out-of-range value.
  InvalidSetting {
    /// Configuration key path.
    path:   String,
    /// Human-readable validation failure reason.
    reason: String,
  },
}

impl From<ConfigError> for PersistenceConfigError {
  fn from(error: ConfigError) -> Self {
    Self::Config(error.to_string())
  }
}

impl Display for PersistenceConfigError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::Config(message) => write!(f, "persistence config error: {message}"),
      | Self::PluginNotFound { plugin_type, plugin_path } => {
        if plugin_path.is_empty() {
          write!(f, "{plugin_type} plugin is not configured, see 'reference.conf'")
        } else {
          write!(f, "{plugin_type} plugin [{plugin_path}] configuration doesn't exist.")
        }
      },
      | Self::InvalidSetting { path, reason } => write!(f, "invalid persistence setting [{path}]: {reason}"),
    }
  }
}

impl Error for PersistenceConfigError {}
