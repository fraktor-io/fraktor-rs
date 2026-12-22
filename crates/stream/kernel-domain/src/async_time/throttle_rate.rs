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

//! Validated throttle rate (`Throttle.scala:39-59`).

use super::{ThrottleMode, ThrottleRateError};

/// The validated `cost` per `per_nanos`, burst and mode of a throttle stage.
///
/// Mirrors the constructor checks and derived values of Pekko's `Throttle`:
/// `nanosBetweenTokens = per.toNanos / cost` and the effective maximum burst, which
/// replaces [`ThrottleRate::AUTOMATIC_MAXIMUM_BURST`] by the number of tokens that
/// arrive in 100 ms (at least one).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThrottleRate {
  cost: i32,
  per_nanos: i64,
  maximum_burst: i32,
  mode: ThrottleMode,
}

impl ThrottleRate {
  /// The sentinel burst that asks for an automatic maximum burst (`Throttle.AutomaticMaximumBurst`).
  pub const AUTOMATIC_MAXIMUM_BURST: i32 = -1;

  /// Validates a rate of `cost` tokens per `per_nanos` nanoseconds (`Throttle.scala:46-59`).
  ///
  /// # Errors
  ///
  /// Returns the first violated requirement in the original's order: a non-positive
  /// `cost`, a non-positive `per_nanos`, a rate above one token per nanosecond, and a
  /// negative effective burst in [`ThrottleMode::Enforcing`].
  pub fn validate(
    cost: i32,
    per_nanos: i64,
    maximum_burst: i32,
    mode: ThrottleMode,
  ) -> Result<Self, ThrottleRateError> {
    if cost <= 0 {
      return Err(ThrottleRateError::CostMustBePositive);
    }
    if per_nanos <= 0 {
      return Err(ThrottleRateError::PerMustBePositive);
    }
    if per_nanos < cost as i64 {
      return Err(ThrottleRateError::RateTooHigh);
    }
    let rate = Self { cost, per_nanos, maximum_burst, mode };
    if matches!(mode, ThrottleMode::Enforcing) && rate.effective_maximum_burst() < 0 {
      return Err(ThrottleRateError::NegativeBurstInEnforcingMode);
    }
    Ok(rate)
  }

  /// Returns the nanoseconds between two tokens (`per.toNanos / cost`).
  #[must_use]
  pub const fn nanos_between_tokens(self) -> i64 {
    self.per_nanos / self.cost as i64
  }

  /// Returns the effective maximum burst (`Throttle.scala:54-56`).
  #[must_use]
  pub const fn effective_maximum_burst(self) -> i64 {
    if self.maximum_burst == Self::AUTOMATIC_MAXIMUM_BURST {
      let per_100_millis = 100_000_000 / self.nanos_between_tokens();
      if per_100_millis < 1 {
        1
      } else {
        per_100_millis
      }
    } else {
      self.maximum_burst as i64
    }
  }

  /// Returns the mode of the throttle.
  #[must_use]
  pub const fn mode(self) -> ThrottleMode {
    self.mode
  }

  /// Returns the cost of one rate unit.
  #[must_use]
  pub const fn cost(self) -> i32 {
    self.cost
  }

  /// Returns the period of the rate, in nanoseconds.
  #[must_use]
  pub const fn per_nanos(self) -> i64 {
    self.per_nanos
  }
}
