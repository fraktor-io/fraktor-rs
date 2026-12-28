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

//! The timeouts of a lease.

use core::{fmt, time::Duration};

use fraktor_coordination_kernel_domain::heartbeat_interval;

use super::{
  config::{HeartbeatInterval, LeaseConfig},
  TimeoutSettingsError,
};

const NANOS_PER_SECOND: u128 = 1_000_000_000;

/// Returns `nanos`, which is no longer than a [`Duration`] that it comes from.
#[expect(clippy::cast_possible_truncation, reason = "both parts come from a duration")]
const fn from_nanos(nanos: u128) -> Duration {
  Duration::new((nanos / NANOS_PER_SECOND) as u64, (nanos % NANOS_PER_SECOND) as u32)
}

/// How often a lease is confirmed, how long it outlives its owner, and how long an operation may
/// take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeoutSettings {
  heartbeat_interval: Duration,
  heartbeat_timeout: Duration,
  operation_timeout: Duration,
}

impl TimeoutSettings {
  /// Creates settings with these values.
  ///
  /// As in Pekko, neither this constructor nor the `with_*` methods compare the interval with the
  /// timeout. [`from_config`](Self::from_config) does (`TimeoutSettings.scala:35-91`).
  #[must_use]
  pub const fn new(heartbeat_interval: Duration, heartbeat_timeout: Duration, operation_timeout: Duration) -> Self {
    Self { heartbeat_interval, heartbeat_timeout, operation_timeout }
  }

  /// Reads the settings from `config` (`TimeoutSettings.scala:22-31`).
  ///
  /// # Errors
  ///
  /// Returns [`TimeoutSettingsError::Missing`] when `config` lacks one of the three keys, and
  /// [`TimeoutSettingsError::HeartbeatIntervalTooLong`] when the interval is not shorter than half
  /// the timeout.
  pub fn from_config(config: &LeaseConfig) -> Result<Self, TimeoutSettingsError> {
    let missing = |key| TimeoutSettingsError::Missing { key };
    let heartbeat_timeout = config.heartbeat_timeout().ok_or(missing("heartbeat-timeout"))?;
    let configured = match config.heartbeat_interval().ok_or(missing("heartbeat-interval"))? {
      | HeartbeatInterval::FromTimeout => None,
      | HeartbeatInterval::Every(interval) => Some(interval.as_nanos()),
    };
    let heartbeat_interval = heartbeat_interval(heartbeat_timeout.as_nanos(), configured)
      .map(from_nanos)
      .ok_or(TimeoutSettingsError::HeartbeatIntervalTooLong { heartbeat_timeout })?;
    let operation_timeout = config.lease_operation_timeout().ok_or(missing("lease-operation-timeout"))?;
    Ok(Self::new(heartbeat_interval, heartbeat_timeout, operation_timeout))
  }

  /// Returns how often the owner confirms that it holds the lease.
  #[must_use]
  pub const fn heartbeat_interval(&self) -> Duration {
    self.heartbeat_interval
  }

  /// Returns how long the lease stays held after its owner crashed.
  #[must_use]
  pub const fn heartbeat_timeout(&self) -> Duration {
    self.heartbeat_timeout
  }

  /// Returns how long an acquire or a release may take.
  #[must_use]
  pub const fn operation_timeout(&self) -> Duration {
    self.operation_timeout
  }

  /// Returns these settings with another heartbeat interval.
  #[must_use]
  pub const fn with_heartbeat_interval(mut self, heartbeat_interval: Duration) -> Self {
    self.heartbeat_interval = heartbeat_interval;
    self
  }

  /// Returns these settings with another heartbeat timeout.
  #[must_use]
  pub const fn with_heartbeat_timeout(mut self, heartbeat_timeout: Duration) -> Self {
    self.heartbeat_timeout = heartbeat_timeout;
    self
  }

  /// Returns these settings with another operation timeout.
  #[must_use]
  pub const fn with_operation_timeout(mut self, operation_timeout: Duration) -> Self {
    self.operation_timeout = operation_timeout;
    self
  }
}

impl fmt::Display for TimeoutSettings {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      formatter,
      "TimeoutSettings({:?}, {:?}, {:?})",
      self.heartbeat_interval, self.heartbeat_timeout, self.operation_timeout
    )
  }
}
