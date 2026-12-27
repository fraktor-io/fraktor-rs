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

//! The configuration of one lease.

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
};
use core::time::Duration;

use super::HeartbeatInterval;

/// One configuration section of a lease, with the keys of `pekko.coordination.lease` and those of
/// its implementation.
///
/// Every key may be left out. The [`LeaseProvider`](crate::lease::provider::LeaseProvider) then
/// takes it from the default section (`LeaseProvider.scala:68-70`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LeaseConfig {
  lease_class: Option<String>,
  heartbeat_timeout: Option<Duration>,
  heartbeat_interval: Option<HeartbeatInterval>,
  lease_operation_timeout: Option<Duration>,
  properties: BTreeMap<String, String>,
}

impl LeaseConfig {
  /// Creates a section without any key.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Returns the section with the defaults of Pekko (`reference.conf:5-23`): no lease class,
  /// timeouts of 120 and 5 seconds, and an interval of 12 seconds.
  #[must_use]
  pub fn reference() -> Self {
    Self::new()
      .with_lease_class("")
      .with_heartbeat_timeout(Duration::from_secs(120))
      .with_heartbeat_interval(HeartbeatInterval::Every(Duration::from_secs(12)))
      .with_lease_operation_timeout(Duration::from_secs(5))
  }

  /// Sets `lease-class`, the name under which the implementation is registered.
  #[must_use]
  pub fn with_lease_class(mut self, name: &str) -> Self {
    self.lease_class = Some(name.to_string());
    self
  }

  /// Sets `heartbeat-timeout`: how long a lease stays held after its owner crashed.
  #[must_use]
  pub const fn with_heartbeat_timeout(mut self, timeout: Duration) -> Self {
    self.heartbeat_timeout = Some(timeout);
    self
  }

  /// Sets `heartbeat-interval`: how often an owner confirms that it still holds the lease.
  #[must_use]
  pub const fn with_heartbeat_interval(mut self, interval: HeartbeatInterval) -> Self {
    self.heartbeat_interval = Some(interval);
    self
  }

  /// Sets `lease-operation-timeout`: how long an acquire or a release may take.
  #[must_use]
  pub const fn with_lease_operation_timeout(mut self, timeout: Duration) -> Self {
    self.lease_operation_timeout = Some(timeout);
    self
  }

  /// Sets `key`, which the implementation reads, to `value`.
  #[must_use]
  pub fn with_property(mut self, key: &str, value: &str) -> Self {
    self.properties.insert(key.to_string(), value.to_string());
    self
  }

  /// Returns this section, completed with the keys of `fallback` that it lacks.
  #[must_use]
  pub fn with_fallback(mut self, fallback: &Self) -> Self {
    self.lease_class = self.lease_class.or_else(|| fallback.lease_class.clone());
    self.heartbeat_timeout = self.heartbeat_timeout.or(fallback.heartbeat_timeout);
    self.heartbeat_interval = self.heartbeat_interval.or(fallback.heartbeat_interval);
    self.lease_operation_timeout = self.lease_operation_timeout.or(fallback.lease_operation_timeout);
    for (key, value) in &fallback.properties {
      self.properties.entry(key.clone()).or_insert_with(|| value.clone());
    }
    self
  }

  /// Returns `lease-class`.
  #[must_use]
  pub fn lease_class(&self) -> Option<&str> {
    self.lease_class.as_deref()
  }

  /// Returns `heartbeat-timeout`.
  #[must_use]
  pub const fn heartbeat_timeout(&self) -> Option<Duration> {
    self.heartbeat_timeout
  }

  /// Returns `heartbeat-interval`.
  #[must_use]
  pub const fn heartbeat_interval(&self) -> Option<HeartbeatInterval> {
    self.heartbeat_interval
  }

  /// Returns `lease-operation-timeout`.
  #[must_use]
  pub const fn lease_operation_timeout(&self) -> Option<Duration> {
    self.lease_operation_timeout
  }

  /// Returns the value of `key`, a key of the implementation.
  #[must_use]
  pub fn property(&self, key: &str) -> Option<&str> {
    self.properties.get(key).map(String::as_str)
  }
}
