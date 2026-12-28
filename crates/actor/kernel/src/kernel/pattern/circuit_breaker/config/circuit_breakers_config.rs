// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Actor-system configuration for identified circuit breakers.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::string::String;
use core::time::Duration;

use fraktor_actor_kernel_domain::pattern::{circuit_breaker_duration_millis, resolve_circuit_breaker_setting};

use crate::kernel::actor::setup::Setup;
use crate::kernel::pattern::circuit_breaker::{
  config::{CircuitBreakerConfig, CircuitBreakerSettings},
  error::CircuitBreakerSettingsError,
};

/// The typed `pekko.circuit-breaker` section of an actor system's setup.
///
/// Sections are keyed by the IDs used in [`CircuitBreaker::lookup`](crate::kernel::pattern::circuit_breaker::CircuitBreaker::lookup).
/// Fields fall back to the section named `default` and then to the values in
/// Pekko's `reference.conf:1454-1493`. Unidentified breakers take their
/// settings from their constructor.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CircuitBreakersConfig {
  sections: BTreeMap<String, CircuitBreakerConfig>,
}

impl Setup for CircuitBreakersConfig {}

impl CircuitBreakersConfig {
  /// Adds or replaces the section for `id`. Use `"default"` to override the
  /// reference defaults for every identified breaker in the system.
  #[must_use]
  pub fn with_section(mut self, id: impl Into<String>, config: CircuitBreakerConfig) -> Self {
    self.sections.insert(id.into(), config);
    self
  }

  /// Returns the effective settings and allowlist of the breaker `id`.
  ///
  /// # Errors
  ///
  /// Returns a [`CircuitBreakerSettingsError`] when the effective section holds
  /// a duration beyond the finite range or a factor that
  /// [`CircuitBreakerSettings`] refuses.
  pub(crate) fn resolve(
    &self,
    id: &str,
  ) -> Result<(CircuitBreakerSettings, BTreeSet<String>), CircuitBreakerSettingsError> {
    let missing = CircuitBreakerConfig::default();
    let named = self.sections.get(id).unwrap_or(&missing);
    let default = self.sections.get("default").unwrap_or(&missing);
    let max_failures = resolve_circuit_breaker_setting(named.max_failures, default.max_failures, 10);
    let call_timeout =
      resolve_circuit_breaker_setting(named.call_timeout, default.call_timeout, Duration::from_secs(10));
    let reset_timeout =
      resolve_circuit_breaker_setting(named.reset_timeout, default.reset_timeout, Duration::from_secs(15));
    let max_reset_timeout = resolve_circuit_breaker_setting(
      named.max_reset_timeout,
      default.max_reset_timeout,
      CircuitBreakerSettings::DEFAULT_MAX_RESET_TIMEOUT,
    );
    let backoff = resolve_circuit_breaker_setting(named.exponential_backoff, default.exponential_backoff, 1.0);
    let random = resolve_circuit_breaker_setting(named.random_factor, default.random_factor, 0.0);
    let allowlist = resolve_circuit_breaker_setting(
      named.exception_allowlist.as_ref(),
      default.exception_allowlist.as_ref(),
      &BTreeSet::new(),
    )
    .clone();
    let settings = CircuitBreakerSettings::new(
      max_failures as u32,
      whole_milliseconds(call_timeout)?,
      whole_milliseconds(reset_timeout)?,
    )
    .with_max_reset_timeout(whole_milliseconds(max_reset_timeout)?)
    .with_exponential_backoff_factor(backoff)?
    .with_random_factor(random)?;
    Ok((settings, allowlist))
  }
}

fn whole_milliseconds(duration: Duration) -> Result<Duration, CircuitBreakerSettingsError> {
  circuit_breaker_duration_millis(duration.as_nanos())
    .map(Duration::from_millis)
    .ok_or(CircuitBreakerSettingsError::DurationOutOfRange(duration))
}
