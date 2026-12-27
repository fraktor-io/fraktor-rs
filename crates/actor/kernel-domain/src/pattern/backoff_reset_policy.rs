// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The reset policy of a backoff supervisor and the checks of its options.

#[cfg(test)]
#[path = "backoff_reset_policy_test.rs"]
mod tests;

use core::time::Duration;

use super::BackoffOptionsRejection;

/// The bits of `1.0_f64`. Every non-negative `f64` up to `1.0` has bits up to
/// these, and every larger number, the infinities and NaN have larger bits.
const ONE_BITS: u64 = 0x3FF0_0000_0000_0000;

/// The bits of `-0.0_f64`, which compares equal to `0.0`.
const NEGATIVE_ZERO_BITS: u64 = 0x8000_0000_0000_0000;

/// When a backoff supervisor sets its restart count back to zero.
///
/// Mirrors `org.apache.pekko.pattern.BackoffReset`
/// (`BackoffOptions.scala:451-454`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackoffResetPolicy {
  /// The count goes back only on an explicit reset request.
  Manual,
  /// The count goes back after the child stays up for the duration.
  Auto(Duration),
}

impl BackoffResetPolicy {
  /// Checks the backoff options and returns the reset policy they stand for:
  /// `configured`, or an automatic reset after `min_backoff` when none is set
  /// (`BackoffOptions.scala:361`, `:415`).
  ///
  /// `random_factor_bits` are the IEEE 754 bits of the random factor
  /// (`f64::to_bits`).
  ///
  /// # Errors
  ///
  /// Returns the first precondition the options break, in the order in which
  /// Pekko checks them (`BackoffOptions.scala:381-388`, `:428-435`).
  pub fn resolve(
    configured: Option<Self>,
    min_backoff: Duration,
    max_backoff: Duration,
    random_factor_bits: u64,
  ) -> Result<Self, BackoffOptionsRejection> {
    if min_backoff.is_zero() {
      return Err(BackoffOptionsRejection::ZeroMinBackoff);
    }
    if max_backoff < min_backoff {
      return Err(BackoffOptionsRejection::MaxBackoffBelowMin);
    }
    if !Self::is_unit_factor(random_factor_bits) {
      return Err(BackoffOptionsRejection::RandomFactorOutOfRange);
    }
    match configured {
      | None => Ok(Self::Auto(min_backoff)),
      | Some(Self::Manual) => Ok(Self::Manual),
      | Some(Self::Auto(reset_backoff)) => {
        if reset_backoff < min_backoff || max_backoff < reset_backoff {
          Err(BackoffOptionsRejection::ResetBackoffOutOfRange(reset_backoff))
        } else {
          Ok(Self::Auto(reset_backoff))
        }
      },
    }
  }

  /// Returns whether the bits are those of a number from `0.0` to `1.0`.
  fn is_unit_factor(bits: u64) -> bool {
    bits <= ONE_BITS || bits == NEGATIVE_ZERO_BITS
  }
}
