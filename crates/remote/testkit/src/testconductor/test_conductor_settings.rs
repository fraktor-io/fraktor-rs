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

use std::time::Duration;

use fraktor_config_kernel::{Config, ConfigError};

/// The settings of the test conductor under `pekko.testconductor`
/// (`Extension.scala`, `reference.conf` of `multi-node-testkit`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TestConductorSettings {
  barrier_timeout: Duration,
}

impl TestConductorSettings {
  /// Creates settings whose barriers wait `barrier_timeout` when a client names no time of its own.
  #[must_use]
  pub const fn new(barrier_timeout: Duration) -> Self {
    Self { barrier_timeout }
  }

  /// Reads the settings from `config`.
  ///
  /// # Errors
  ///
  /// Fails when `pekko.testconductor.barrier-timeout` is missing or is no duration.
  pub fn from_config(config: &Config) -> Result<Self, ConfigError> {
    config.get_duration("pekko.testconductor.barrier-timeout").map(Self::new)
  }

  /// Returns how long a barrier waits for all clients.
  #[must_use]
  pub const fn barrier_timeout(&self) -> Duration {
    self.barrier_timeout
  }
}

impl Default for TestConductorSettings {
  /// The values of `reference.conf`.
  fn default() -> Self {
    Self::new(Duration::from_secs(30))
  }
}
