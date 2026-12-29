// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Assertion timing settings for [`PersistenceTestKit`](super::PersistenceTestKit) and
//! [`SnapshotTestKit`](super::SnapshotTestKit)
//! (`persistence-testkit/src/main/resources/reference.conf:10-28`).

use std::time::Duration;

/// Assertion timeout and poll interval defaults matching Apache Pekko `persistence-testkit`
/// (`assert-timeout = 3s`, `assert-poll-interval = 100ms`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PersistenceTestKitSettings {
  assert_timeout: Duration,
  poll_interval: Duration,
}

impl PersistenceTestKitSettings {
  /// Creates defaults matching `persistence-testkit/src/main/resources/reference.conf:15-17`.
  #[must_use]
  pub const fn new() -> Self {
    Self { assert_timeout: Duration::from_secs(3), poll_interval: Duration::from_millis(100) }
  }

  /// Overrides the maximum duration awaited by assertion helpers (`assert-timeout`).
  #[must_use]
  pub const fn with_assert_timeout(mut self, timeout: Duration) -> Self {
    self.assert_timeout = timeout;
    self
  }

  /// Overrides the polling interval for assertion helpers (`assert-poll-interval`).
  #[must_use]
  pub const fn with_poll_interval(mut self, interval: Duration) -> Self {
    self.poll_interval = interval;
    self
  }

  /// Returns the configured assertion timeout.
  #[must_use]
  pub const fn assert_timeout(&self) -> Duration {
    self.assert_timeout
  }

  /// Returns the configured poll interval.
  #[must_use]
  pub const fn poll_interval(&self) -> Duration {
    self.poll_interval
  }
}

impl Default for PersistenceTestKitSettings {
  fn default() -> Self {
    Self::new()
  }
}
