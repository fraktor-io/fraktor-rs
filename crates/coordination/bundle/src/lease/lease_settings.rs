// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The settings of a lease.

use alloc::string::{String, ToString};
use core::fmt;

use super::{config::LeaseConfig, TimeoutSettings, TimeoutSettingsError};

/// What an implementation knows about the lease that it makes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseSettings {
  lease_name: String,
  owner_name: String,
  timeout_settings: TimeoutSettings,
  lease_config: LeaseConfig,
}

impl LeaseSettings {
  /// Creates settings with these values.
  #[must_use]
  pub fn new(lease_name: &str, owner_name: &str, timeout_settings: TimeoutSettings, lease_config: LeaseConfig) -> Self {
    Self { lease_name: lease_name.to_string(), owner_name: owner_name.to_string(), timeout_settings, lease_config }
  }

  /// Creates the settings of the lease `lease_name` for `owner_name` and reads the timeouts from
  /// `lease_config` (`LeaseSettings.scala:19-21`).
  ///
  /// # Errors
  ///
  /// Fails as [`TimeoutSettings::from_config`] does.
  pub fn from_config(
    lease_config: LeaseConfig,
    lease_name: &str,
    owner_name: &str,
  ) -> Result<Self, TimeoutSettingsError> {
    let timeout_settings = TimeoutSettings::from_config(&lease_config)?;
    Ok(Self::new(lease_name, owner_name, timeout_settings, lease_config))
  }

  /// Returns the name of the lease resource.
  #[must_use]
  pub fn lease_name(&self) -> &str {
    &self.lease_name
  }

  /// Returns the name of the owner that acquires the lease.
  #[must_use]
  pub fn owner_name(&self) -> &str {
    &self.owner_name
  }

  /// Returns the timeouts.
  #[must_use]
  pub const fn timeout_settings(&self) -> &TimeoutSettings {
    &self.timeout_settings
  }

  /// Returns the completed configuration section, with the keys of the implementation.
  #[must_use]
  pub const fn lease_config(&self) -> &LeaseConfig {
    &self.lease_config
  }

  /// Returns these settings with other timeouts.
  #[must_use]
  pub const fn with_timeout_settings(mut self, timeout_settings: TimeoutSettings) -> Self {
    self.timeout_settings = timeout_settings;
    self
  }
}

impl fmt::Display for LeaseSettings {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "LeaseSettings({}, {}, {})", self.lease_name, self.owner_name, self.timeout_settings)
  }
}
