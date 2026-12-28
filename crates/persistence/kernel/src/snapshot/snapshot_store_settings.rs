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

//! The settings that every snapshot store plugin has.

use core::time::Duration;

use fraktor_actor_kernel::kernel::pattern::circuit_breaker::config::CircuitBreakerSettings;

/// What the configuration of a snapshot store holds for [`SnapshotStore`].
///
/// The defaults are those of `pekko.persistence.snapshot-store-plugin-fallback`
/// (`reference.conf:183-210`).
///
/// [`SnapshotStore`]: super::SnapshotStore
#[derive(Clone, Debug)]
pub struct SnapshotStoreSettings {
  circuit_breaker: CircuitBreakerSettings,
  snapshot_is_optional: bool,
  only_one_snapshot: bool,
}

impl SnapshotStoreSettings {
  /// Creates the default settings: 5 failures open the circuit breaker, a call
  /// times out after 20 seconds, the breaker tries again after 60 seconds,
  /// `snapshot-is-optional` is `false`, and `only-one-snapshot` is `false`.
  #[must_use]
  pub const fn new() -> Self {
    let circuit_breaker = CircuitBreakerSettings::new(5, Duration::from_secs(20), Duration::from_secs(60));
    Self { circuit_breaker, snapshot_is_optional: false, only_one_snapshot: false }
  }

  /// Uses `settings` for the breaker around the calls of the snapshot store
  /// (`circuit-breaker`).
  #[must_use]
  pub const fn with_circuit_breaker(mut self, settings: CircuitBreakerSettings) -> Self {
    self.circuit_breaker = settings;
    self
  }

  /// Sets whether a snapshot load failure is ignored and recovery falls back to
  /// replaying all events (`snapshot-is-optional`, default `false`).
  #[must_use]
  pub const fn with_snapshot_is_optional(mut self, optional: bool) -> Self {
    self.snapshot_is_optional = optional;
    self
  }

  /// Sets whether the plugin stores only the latest snapshot (`only-one-snapshot`,
  /// default `false`).
  #[must_use]
  pub const fn with_only_one_snapshot(mut self, only_one: bool) -> Self {
    self.only_one_snapshot = only_one;
    self
  }

  /// Returns the circuit breaker settings of this snapshot store.
  #[must_use]
  pub const fn circuit_breaker(&self) -> CircuitBreakerSettings {
    self.circuit_breaker
  }

  /// Returns whether a snapshot load failure may be ignored (`snapshot-is-optional`).
  #[must_use]
  pub const fn snapshot_is_optional(&self) -> bool {
    self.snapshot_is_optional
  }

  /// Returns whether the plugin stores only the latest snapshot (`only-one-snapshot`).
  #[must_use]
  pub const fn only_one_snapshot(&self) -> bool {
    self.only_one_snapshot
  }
}

impl Default for SnapshotStoreSettings {
  fn default() -> Self {
    Self::new()
  }
}
