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

//! Extension-level persistence settings (`PersistenceSettings`, `Persistence.scala:38-67`,
//! `reference.conf:25-39,221-235`).

use alloc::string::String;
use core::time::Duration;

use crate::classic::AtLeastOnceDeliveryConfig;

/// Default durable state store recovery timeout (`reference.conf:233`).
const DEFAULT_STATE_RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Settings exposed by the [`Persistence`](super::Persistence) extension
/// (`Persistence.scala:38-67`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistenceSettings {
  at_least_once_delivery: AtLeastOnceDeliveryConfig,
  publish_plugin_commands: bool,
  state_plugin: String,
  state_recovery_timeout: Duration,
}

impl PersistenceSettings {
  /// Creates settings with Apache Pekko v2.0.0 `reference.conf` defaults.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      at_least_once_delivery: AtLeastOnceDeliveryConfig::new(),
      publish_plugin_commands: false,
      state_plugin: String::new(),
      state_recovery_timeout: DEFAULT_STATE_RECOVERY_TIMEOUT,
    }
  }

  /// Sets the default [`AtLeastOnceDeliveryConfig`] (`at-least-once-delivery.*`).
  #[must_use]
  pub const fn with_at_least_once_delivery(mut self, config: AtLeastOnceDeliveryConfig) -> Self {
    self.at_least_once_delivery = config;
    self
  }

  /// Sets whether handled plugin commands are published to the event stream
  /// (`publish-plugin-commands`).
  #[must_use]
  pub const fn with_publish_plugin_commands(mut self, enabled: bool) -> Self {
    self.publish_plugin_commands = enabled;
    self
  }

  /// Sets the default durable state store plugin id (`state.plugin`).
  #[must_use]
  pub fn with_state_plugin(mut self, plugin_id: String) -> Self {
    self.state_plugin = plugin_id;
    self
  }

  /// Sets the fallback durable state store recovery timeout
  /// (`state-plugin-fallback.recovery-timeout`).
  #[must_use]
  pub const fn with_state_recovery_timeout(mut self, timeout: Duration) -> Self {
    self.state_recovery_timeout = timeout;
    self
  }

  pub(super) const fn set_publish_plugin_commands(&mut self, enabled: bool) {
    self.publish_plugin_commands = enabled;
  }

  pub(super) const fn set_at_least_once_delivery(&mut self, config: AtLeastOnceDeliveryConfig) {
    self.at_least_once_delivery = config;
  }

  pub(super) const fn set_state_recovery_timeout(&mut self, timeout: Duration) {
    self.state_recovery_timeout = timeout;
  }

  /// Returns the default [`AtLeastOnceDeliveryConfig`].
  #[must_use]
  pub const fn at_least_once_delivery(&self) -> AtLeastOnceDeliveryConfig {
    self.at_least_once_delivery
  }

  /// Returns whether handled plugin commands are published to the event stream.
  #[must_use]
  pub const fn publish_plugin_commands(&self) -> bool {
    self.publish_plugin_commands
  }

  /// Returns the default durable state store plugin path (`state.plugin`), or `""` when unset.
  #[must_use]
  pub fn state_plugin(&self) -> &str {
    &self.state_plugin
  }

  /// Returns the fallback durable state store recovery timeout.
  #[must_use]
  pub const fn state_recovery_timeout(&self) -> Duration {
    self.state_recovery_timeout
  }
}

impl Default for PersistenceSettings {
  fn default() -> Self {
    Self::new()
  }
}
