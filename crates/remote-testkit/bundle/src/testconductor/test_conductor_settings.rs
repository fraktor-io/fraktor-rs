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

/// The settings of the test conductor under `pekko.testconductor`
/// (`Extension.scala:64-73`, `reference.conf` of `multi-node-testkit`).
///
/// The settings of the socket workers and of the packets that the failure injector splits have no use
/// for a control channel in memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TestConductorSettings {
  barrier_timeout: Duration,
  query_timeout: Duration,
  connect_timeout: Duration,
  client_reconnects: u32,
  reconnect_backoff: Duration,
}

impl TestConductorSettings {
  /// Creates settings whose barriers wait `barrier_timeout` when a client names no time of its own.
  /// The other settings are those of `reference.conf`.
  #[must_use]
  pub const fn new(barrier_timeout: Duration) -> Self {
    Self {
      barrier_timeout,
      query_timeout: Duration::from_secs(10),
      connect_timeout: Duration::from_secs(20),
      client_reconnects: 30,
      reconnect_backoff: Duration::from_secs(1),
    }
  }

  /// Sets how long a question to the controller waits for its answer.
  #[must_use]
  pub const fn with_query_timeout(self, query_timeout: Duration) -> Self {
    Self { query_timeout, ..self }
  }

  /// Sets how long a client tries to reach the controller, and how often, with `backoff` between two
  /// attempts.
  #[must_use]
  pub const fn with_connect(self, connect_timeout: Duration, client_reconnects: u32, backoff: Duration) -> Self {
    Self { connect_timeout, client_reconnects, reconnect_backoff: backoff, ..self }
  }

  /// Returns how long a barrier waits for all clients.
  #[must_use]
  pub const fn barrier_timeout(&self) -> Duration {
    self.barrier_timeout
  }

  /// Returns how long a question to the controller waits for its answer.
  #[must_use]
  pub const fn query_timeout(&self) -> Duration {
    self.query_timeout
  }

  pub(super) const fn connect_timeout(&self) -> Duration {
    self.connect_timeout
  }

  pub(super) const fn client_reconnects(&self) -> u32 {
    self.client_reconnects
  }

  pub(super) const fn reconnect_backoff(&self) -> Duration {
    self.reconnect_backoff
  }
}

impl Default for TestConductorSettings {
  /// The values of `reference.conf`.
  fn default() -> Self {
    Self::new(Duration::from_secs(30))
  }
}
