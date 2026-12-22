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

//! The multiplier for scaled test-kit timeouts.

use core::time::Duration;

// Stands in for the `pekko.test.timefactor` that a Pekko build raises through
// a system property on a slow machine.
use std::env;
const TEST_TIME_FACTOR_ENV: &str = "FRAKTOR_TEST_TIME_FACTOR";
const MIN_ENV_TIME_FACTOR: f64 = 1.0;

/// A finite, positive multiplier for test-kit durations.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TestTimeFactor(f64);

impl TestTimeFactor {
  /// Creates a test time factor.
  ///
  /// # Panics
  ///
  /// Panics when `factor` is not finite and strictly positive.
  pub fn new(factor: f64) -> Self {
    assert!(factor.is_finite() && factor > 0.0, "the time factor must be a finite positive number, was {factor}");
    Self(factor)
  }

  /// Returns the factor that `FRAKTOR_TEST_TIME_FACTOR` names, clamped to at
  /// least `1.0`, or `1.0` when it is unset or is not a finite positive number.
  pub fn from_env() -> Self {
    Self::from_env_value(env::var(TEST_TIME_FACTOR_ENV).ok().as_deref())
  }

  pub(crate) fn from_env_value(value: Option<&str>) -> Self {
    value
      .and_then(|text| text.trim().parse::<f64>().ok())
      .filter(|factor| factor.is_finite() && *factor > 0.0)
      .map_or_else(Self::default, |factor| Self(factor.max(MIN_ENV_TIME_FACTOR)))
  }

  pub(super) fn value(self) -> f64 {
    self.0
  }

  /// Scales a test duration, including a wall-clock wait outside an actor system.
  ///
  /// Saturates to [`Duration::MAX`] if the scaled duration overflows `Duration`.
  pub fn dilated(self, duration: Duration) -> Duration {
    if duration.is_zero() {
      return Duration::ZERO;
    }
    Duration::try_from_secs_f64(duration.as_secs_f64() * self.0).unwrap_or(Duration::MAX)
  }
}

impl Default for TestTimeFactor {
  fn default() -> Self {
    Self(1.0)
  }
}
