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

//! The settings of a circuit breaker.

use core::time::Duration;

use fraktor_actor_kernel_domain::pattern::BackoffFactor;

use crate::kernel::pattern::circuit_breaker::error::CircuitBreakerSettingsError;

/// The settings of a circuit breaker.
///
/// Mirrors the constructor parameters of
/// `org.apache.pekko.pattern.CircuitBreaker` (`CircuitBreaker.scala:133-215`).
/// The defaults of the short constructor are those of the long one: a maximum
/// reset timeout of 36500 days, an exponential backoff factor of 1.0 and a
/// random factor of 0.0.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CircuitBreakerSettings {
  max_failures: u32,
  call_timeout: Duration,
  reset_timeout: Duration,
  max_reset_timeout: Duration,
  exponential_backoff_factor: f64,
  random_factor: f64,
}

impl CircuitBreakerSettings {
  /// The maximum reset timeout of the short Pekko constructor, `36500.days`.
  pub const DEFAULT_MAX_RESET_TIMEOUT: Duration = Duration::from_secs(36_500 * 24 * 60 * 60);

  /// Creates the settings of a breaker that opens after `max_failures`
  /// failures, arms a call timer of `call_timeout` for each call (none for a
  /// zero `call_timeout`) and waits `reset_timeout` before it lets a probe
  /// through. A call ends with the call timeout only when its timer settles
  /// it before the body does, so a body that outlasts `call_timeout` still
  /// returns its own outcome while the scheduler has not fired the timer.
  ///
  /// The breaker opens when its failure count reaches `max_failures`
  /// exactly, so a `max_failures` of 0 never opens it, as in Pekko, whose
  /// constructor accepts any `maxFailures` and trips on
  /// `incrementAndGet() == maxFailures` (`CircuitBreaker.scala:145-146`, `:935`).
  #[must_use]
  pub const fn new(max_failures: u32, call_timeout: Duration, reset_timeout: Duration) -> Self {
    Self {
      max_failures,
      call_timeout,
      reset_timeout,
      max_reset_timeout: Self::DEFAULT_MAX_RESET_TIMEOUT,
      exponential_backoff_factor: 1.0,
      random_factor: 0.0,
    }
  }

  /// Returns the settings with the upper bound of the reset timeout.
  #[must_use]
  pub const fn with_max_reset_timeout(mut self, max_reset_timeout: Duration) -> Self {
    self.max_reset_timeout = max_reset_timeout;
    self
  }

  /// Returns the settings with an exponential backoff of factor 2.0 up to
  /// `max_reset_timeout`, as Pekko's `withExponentialBackoff`
  /// (`CircuitBreaker.scala:217-228`).
  #[must_use]
  pub const fn with_exponential_backoff(mut self, max_reset_timeout: Duration) -> Self {
    self.max_reset_timeout = max_reset_timeout;
    self.exponential_backoff_factor = 2.0;
    self
  }

  /// Returns the settings with the factor the reset timeout grows by each
  /// time the breaker opens again.
  ///
  /// # Errors
  ///
  /// Returns [`CircuitBreakerSettingsError::ExponentialBackoffFactorTooSmall`]
  /// when the factor is below 1.0 or NaN, as Pekko's constructor `require`s
  /// (`CircuitBreaker.scala:145`).
  pub fn with_exponential_backoff_factor(mut self, factor: f64) -> Result<Self, CircuitBreakerSettingsError> {
    if !BackoffFactor::from_bits(factor.to_bits()).is_exponential_backoff_factor() {
      return Err(CircuitBreakerSettingsError::ExponentialBackoffFactorTooSmall(factor));
    }
    self.exponential_backoff_factor = factor;
    Ok(self)
  }

  /// Returns the settings with the random part of the backoff: each opening
  /// multiplies the next reset timeout by `1 + r * random_factor`, `r` drawn
  /// from 0 (inclusive) to 1 (exclusive).
  ///
  /// # Errors
  ///
  /// Returns [`CircuitBreakerSettingsError::RandomFactorOutOfRange`] when the
  /// factor is outside 0.0 to 1.0 or NaN, as Pekko's constructor `require`s
  /// (`CircuitBreaker.scala:146`).
  pub fn with_random_factor(mut self, random_factor: f64) -> Result<Self, CircuitBreakerSettingsError> {
    if !BackoffFactor::from_bits(random_factor.to_bits()).is_random_factor() {
      return Err(CircuitBreakerSettingsError::RandomFactorOutOfRange(random_factor));
    }
    self.random_factor = random_factor;
    Ok(self)
  }

  /// Returns the number of failures that opens the breaker.
  #[must_use]
  pub const fn max_failures(&self) -> u32 {
    self.max_failures
  }

  /// Returns the call timeout; zero means no timeout.
  #[must_use]
  pub const fn call_timeout(&self) -> Duration {
    self.call_timeout
  }

  /// Returns the configured reset timeout.
  #[must_use]
  pub const fn reset_timeout(&self) -> Duration {
    self.reset_timeout
  }

  /// Returns the upper bound of the reset timeout.
  #[must_use]
  pub const fn max_reset_timeout(&self) -> Duration {
    self.max_reset_timeout
  }

  /// Returns the exponential backoff factor.
  #[must_use]
  pub const fn exponential_backoff_factor(&self) -> f64 {
    self.exponential_backoff_factor
  }

  /// Returns the random factor of the backoff.
  #[must_use]
  pub const fn random_factor(&self) -> f64 {
    self.random_factor
  }

  /// Returns the next reset timeout Pekko computes on entering the open state:
  /// `current * exponentialBackoffFactor * rnd`, or `current` when the product
  /// is infinite (`CircuitBreaker.scala:1058-1062`). `draw` is a number from 0
  /// (inclusive) to 1 (exclusive).
  ///
  /// Each multiplication rounds to whole nanoseconds, as Scala's
  /// `FiniteDuration * Double` does (`fromNanos(toNanos * factor)`, which
  /// rounds with `Math.round`): `1ns * 1.5 * 1.5` is `2ns * 1.5`, so `3ns`.
  ///
  /// Returns `None` when a product is finite but beyond Pekko's range of
  /// `Long.MaxValue` nanoseconds, where Scala's `fromNanos` throws and Pekko's
  /// `Open._enter` stops before it moves the reset timeout.
  #[must_use]
  pub fn backoff_candidate(&self, current: Duration, draw: f64) -> Option<Duration> {
    let rnd = 1.0 + draw * self.random_factor;
    let Some(scaled) = Self::scale_nanos(current.as_nanos() as f64, self.exponential_backoff_factor)? else {
      return Some(current);
    };
    let Some(scaled) = Self::scale_nanos(scaled as f64, rnd)? else {
      return Some(current);
    };
    Some(Duration::from_nanos(scaled))
  }

  /// Scala's `fromNanos(nanos * factor)`: `Some(None)` for an infinite
  /// product (`0 * inf` included, which Scala also makes infinite), the
  /// product rounded half up to whole nanoseconds, or `None` when it is finite
  /// and beyond `Long.MaxValue`. The rounding splits off the fraction, as
  /// `Math.round` does, so adding one half cannot round the sum up.
  fn scale_nanos(nanos: f64, factor: f64) -> Option<Option<u64>> {
    let product = nanos * factor;
    if !product.is_finite() {
      return Some(None);
    }
    if product > i64::MAX as f64 {
      return None;
    }
    let whole = product as u64;
    let half_up = product - whole as f64 >= 0.5;
    Some(Some((whole + u64::from(half_up)).min(i64::MAX as u64)))
  }
}
