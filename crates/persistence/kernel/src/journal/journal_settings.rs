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

//! The settings that every journal has.

use core::time::Duration;

use fraktor_actor_kernel::kernel::pattern::circuit_breaker::CircuitBreakerSettings;

/// What the configuration of a journal holds for [`AsyncWriteJournal`].
///
/// The defaults are those of `pekko.persistence.journal-plugin-fallback`
/// (`reference.conf`).
///
/// [`AsyncWriteJournal`]: super::AsyncWriteJournal
#[derive(Clone, Debug)]
pub struct JournalSettings {
  circuit_breaker: CircuitBreakerSettings,
  write_response_global_order: bool,
}

impl JournalSettings {
  /// Creates the default settings: 10 failures open the circuit breaker, a call
  /// times out after 10 seconds, the breaker tries again after 30 seconds, and
  /// the responses to writes come in the order of the requests.
  #[must_use]
  pub const fn new() -> Self {
    let circuit_breaker = CircuitBreakerSettings::new(10, Duration::from_secs(10), Duration::from_secs(30));
    Self { circuit_breaker, write_response_global_order: true }
  }

  /// Uses `settings` for the breaker around the calls of the journal
  /// (`circuit-breaker`). Its call timeout also ends a write that bypasses the
  /// breaker.
  #[must_use]
  pub const fn with_circuit_breaker(mut self, settings: CircuitBreakerSettings) -> Self {
    self.circuit_breaker = settings;
    self
  }

  /// Sets whether the journal answers all writes in the order of the requests
  /// (`write-response-global-order`). Without it, a slow write of one persistent
  /// actor does not hold up the responses to others.
  #[must_use]
  pub const fn with_write_response_global_order(mut self, enabled: bool) -> Self {
    self.write_response_global_order = enabled;
    self
  }

  pub(super) const fn circuit_breaker(&self) -> CircuitBreakerSettings {
    self.circuit_breaker
  }

  pub(super) const fn write_response_global_order(&self) -> bool {
    self.write_response_global_order
  }
}

impl Default for JournalSettings {
  fn default() -> Self {
    Self::new()
  }
}
