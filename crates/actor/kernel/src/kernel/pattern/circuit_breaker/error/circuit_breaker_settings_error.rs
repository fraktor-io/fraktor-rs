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

//! The failure of building circuit breaker settings from invalid values.

use core::error::Error;
use core::fmt;
use core::time::Duration;

/// A value that the settings of a circuit breaker do not accept.
///
/// Mirrors the `require` checks of Pekko's constructor
/// (`CircuitBreaker.scala:145-146`) and the limit of the `FiniteDuration`s its
/// registry reads from the configuration
/// (`CircuitBreakersRegistry.scala:78-80`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum CircuitBreakerSettingsError {
  /// The exponential backoff factor is below 1.0, or not a number.
  ExponentialBackoffFactorTooSmall(f64),
  /// The random factor is outside 0.0 to 1.0, or not a number.
  RandomFactorOutOfRange(f64),
  /// A configured duration exceeds the range of a finite duration.
  DurationOutOfRange(Duration),
}

impl fmt::Display for CircuitBreakerSettingsError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ExponentialBackoffFactorTooSmall(factor) => {
        write!(formatter, "exponentialBackoffFactor must be >= 1.0, was {factor}")
      },
      | Self::RandomFactorOutOfRange(factor) => {
        write!(formatter, "randomFactor must be between 0.0 and 1.0, was {factor}")
      },
      | Self::DurationOutOfRange(duration) => {
        write!(formatter, "circuit breaker duration exceeds the finite nanosecond range, was {duration:?}")
      },
    }
  }
}

impl Error for CircuitBreakerSettingsError {}
