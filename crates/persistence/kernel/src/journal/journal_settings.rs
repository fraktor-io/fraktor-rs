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

use fraktor_actor_kernel::kernel::pattern::circuit_breaker::config::CircuitBreakerSettings;

use super::ReplayFilterSettings;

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
  replay_batch_size: u64,
  replay_filter: ReplayFilterSettings,
  recovery_event_timeout: Duration,
}

impl JournalSettings {
  /// Creates the default settings: 10 failures open the circuit breaker, a call
  /// times out after 10 seconds, the breaker tries again after 30 seconds, the
  /// responses to writes come in the order of the requests, a replay waits for
  /// the persistent actor after 1000 events, and `recovery-event-timeout` is 30
  /// seconds (`reference.conf:104`).
  #[must_use]
  pub const fn new() -> Self {
    let circuit_breaker = CircuitBreakerSettings::new(10, Duration::from_secs(10), Duration::from_secs(30));
    Self {
      circuit_breaker,
      write_response_global_order: true,
      replay_batch_size: 1000,
      replay_filter: ReplayFilterSettings::new(),
      recovery_event_timeout: Duration::from_secs(30),
    }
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

  /// Sets how many events a replay sends before it waits for the persistent
  /// actor to have handled them (`replay-batch-size`). With 0, the journal does
  /// not start.
  #[must_use]
  pub const fn with_replay_batch_size(mut self, events: u64) -> Self {
    self.replay_batch_size = events;
    self
  }

  /// Uses `settings` for the filter that checks replayed events
  /// (`replay-filter`).
  #[must_use]
  pub const fn with_replay_filter(mut self, settings: ReplayFilterSettings) -> Self {
    self.replay_filter = settings;
    self
  }

  /// Sets the timeout between individual recovery events or for snapshot loading
  /// (`recovery-event-timeout`, default `30s`, `reference.conf:104`).
  #[must_use]
  pub const fn with_recovery_event_timeout(mut self, timeout: Duration) -> Self {
    self.recovery_event_timeout = timeout;
    self
  }

  /// Returns the timeout between individual recovery events or for snapshot loading
  /// (`recovery-event-timeout`).
  #[must_use]
  pub const fn recovery_event_timeout(&self) -> Duration {
    self.recovery_event_timeout
  }

  /// Returns the circuit breaker settings of this journal (`circuit-breaker`).
  #[must_use]
  pub const fn circuit_breaker(&self) -> CircuitBreakerSettings {
    self.circuit_breaker
  }

  /// Returns whether the journal preserves global write response order
  /// (`write-response-global-order`).
  #[must_use]
  pub const fn write_response_global_order(&self) -> bool {
    self.write_response_global_order
  }

  /// Returns the replay batch size (`replay-batch-size`).
  #[must_use]
  pub const fn replay_batch_size(&self) -> u64 {
    self.replay_batch_size
  }

  /// Returns the replay filter settings (`replay-filter`).
  #[must_use]
  pub const fn replay_filter(&self) -> ReplayFilterSettings {
    self.replay_filter
  }
}

impl Default for JournalSettings {
  fn default() -> Self {
    Self::new()
  }
}
