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

//! The ranges of the factors that a backoff takes.

#[cfg(test)]
#[path = "backoff_factor_test.rs"]
mod tests;

/// The bits of `1.0_f64`. Every non-negative `f64` up to `1.0` has bits up to
/// these, and every larger number, the infinities and NaN have larger bits.
const ONE_BITS: u64 = 0x3FF0_0000_0000_0000;

/// The bits of the positive infinity. The bits above these are those of NaN and
/// of the numbers with a sign.
const INFINITY_BITS: u64 = 0x7FF0_0000_0000_0000;

/// The bits of `-0.0_f64`, which compares equal to `0.0`.
const NEGATIVE_ZERO_BITS: u64 = 0x8000_0000_0000_0000;

/// The random factor or the exponential backoff factor of a backoff, before its
/// range is checked.
///
/// It holds the IEEE 754 bits of an `f64` (`f64::to_bits`), so two NaNs with the
/// same bits are equal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackoffFactor(u64);

impl BackoffFactor {
  /// Creates the factor with the bits of an `f64`.
  #[must_use]
  pub const fn from_bits(bits: u64) -> Self {
    Self(bits)
  }

  /// Returns whether the factor is a number from `0.0` to `1.0`, as Pekko
  /// requires of a random factor (`BackoffOptions.scala:383`,
  /// `CircuitBreaker.scala:146`).
  #[must_use]
  pub const fn is_random_factor(self) -> bool {
    self.0 <= ONE_BITS || self.0 == NEGATIVE_ZERO_BITS
  }

  /// Returns whether the factor is at least `1.0`, as Pekko requires of an
  /// exponential backoff factor (`CircuitBreaker.scala:145`). The positive
  /// infinity is, NaN is not.
  #[must_use]
  pub const fn is_exponential_backoff_factor(self) -> bool {
    ONE_BITS <= self.0 && self.0 <= INFINITY_BITS
  }
}
