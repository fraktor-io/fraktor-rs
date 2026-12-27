// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How a singleton or a shard region uses a lease.

use alloc::string::{String, ToString};
use core::{fmt, time::Duration};

use fraktor_actor_kernel::kernel::timing::pretty_duration::PrettyDurationInput;

/// Which lease a cluster singleton or an entity type of cluster sharding uses.
///
/// With a custom lease name, each singleton and each entity type needs a name of its own. Without
/// one, the name is derived from those of the actor system and the other components, which may
/// become too long (`LeaseUsageSettings.scala:22-26`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseUsageSettings {
  lease_implementation: String,
  lease_retry_interval: Duration,
  lease_name: String,
}

impl LeaseUsageSettings {
  /// Creates settings with a derived lease name.
  ///
  /// `lease_implementation` is the path of the configuration section of the lease, and
  /// `lease_retry_interval` the time until another attempt to acquire it.
  #[must_use]
  pub fn new(lease_implementation: &str, lease_retry_interval: Duration) -> Self {
    Self { lease_implementation: lease_implementation.to_string(), lease_retry_interval, lease_name: String::new() }
  }

  /// Returns the path of the configuration section of the lease.
  #[must_use]
  pub fn lease_implementation(&self) -> &str {
    &self.lease_implementation
  }

  /// Returns the time until another attempt to acquire the lease.
  #[must_use]
  pub const fn lease_retry_interval(&self) -> Duration {
    self.lease_retry_interval
  }

  /// Returns the custom lease name, or an empty text when the name is derived.
  #[must_use]
  pub fn lease_name(&self) -> &str {
    &self.lease_name
  }

  /// Returns these settings with a custom lease name.
  ///
  /// Cluster sharding appends the identifier of the shard to it, so that each shard has its own
  /// lease (`LeaseUsageSettings.scala:43-51`).
  #[must_use]
  pub fn with_lease_name(mut self, name: &str) -> Self {
    self.lease_name = name.to_string();
    self
  }
}

impl fmt::Display for LeaseUsageSettings {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let interval = PrettyDurationInput::Finite(self.lease_retry_interval).pretty();
    write!(formatter, "LeaseUsageSettings({}, {interval}", self.lease_implementation)?;
    if !self.lease_name.is_empty() {
      write!(formatter, ", {}", self.lease_name)?;
    }
    formatter.write_str(")")
  }
}
