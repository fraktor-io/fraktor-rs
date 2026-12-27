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

//! The failure of building a backoff supervisor from invalid options.

use core::error::Error;
use core::fmt;
use core::time::Duration;

use fraktor_actor_kernel_domain::pattern::{BackoffFactor, BackoffOptionsRejection, BackoffResetPolicy};

/// The options of a backoff supervisor break one of its preconditions.
///
/// Mirrors the `require` checks of `BackoffOnStopOptionsImpl.props` and
/// `BackoffOnFailureOptionsImpl.props` (`BackoffOptions.scala:380-388`,
/// `:427-435`), in the order in which Pekko makes them.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum BackoffOptionsError {
  /// The minimum backoff is zero.
  ZeroMinBackoff,
  /// The maximum backoff is below the minimum backoff.
  MaxBackoffBelowMin {
    /// The configured minimum backoff.
    min_backoff: Duration,
    /// The configured maximum backoff.
    max_backoff: Duration,
  },
  /// The random factor is outside 0.0 to 1.0, or not a number.
  RandomFactorOutOfRange(f64),
  /// The automatic reset lies outside the minimum to the maximum backoff.
  ResetBackoffOutOfRange {
    /// The configured automatic reset.
    reset_backoff: Duration,
    /// The configured minimum backoff.
    min_backoff: Duration,
    /// The configured maximum backoff.
    max_backoff: Duration,
  },
}

impl BackoffOptionsError {
  /// Returns the reset policy the backoff options stand for, or the first
  /// precondition they break with the values that break it.
  pub(crate) fn check(
    configured: Option<BackoffResetPolicy>,
    min_backoff: Duration,
    max_backoff: Duration,
    random_factor: f64,
  ) -> Result<BackoffResetPolicy, Self> {
    let factor = BackoffFactor::from_bits(random_factor.to_bits());
    BackoffResetPolicy::resolve(configured, min_backoff, max_backoff, factor).map_err(|rejection| match rejection {
      | BackoffOptionsRejection::ZeroMinBackoff => Self::ZeroMinBackoff,
      | BackoffOptionsRejection::MaxBackoffBelowMin => Self::MaxBackoffBelowMin { min_backoff, max_backoff },
      | BackoffOptionsRejection::RandomFactorOutOfRange => Self::RandomFactorOutOfRange(random_factor),
      | BackoffOptionsRejection::ResetBackoffOutOfRange(reset_backoff) => {
        Self::ResetBackoffOutOfRange { reset_backoff, min_backoff, max_backoff }
      },
    })
  }
}

impl fmt::Display for BackoffOptionsError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ZeroMinBackoff => formatter.write_str("minBackoff must be > 0"),
      | Self::MaxBackoffBelowMin { min_backoff, max_backoff } => {
        write!(formatter, "maxBackoff must be >= minBackoff, was {max_backoff:?} with minBackoff {min_backoff:?}")
      },
      | Self::RandomFactorOutOfRange(factor) => {
        write!(formatter, "randomFactor must be between 0.0 and 1.0, was {factor}")
      },
      | Self::ResetBackoffOutOfRange { reset_backoff, min_backoff, max_backoff } => write!(
        formatter,
        "resetBackoff must be between minBackoff and maxBackoff, was {reset_backoff:?} outside {min_backoff:?} to \
         {max_backoff:?}"
      ),
    }
  }
}

impl Error for BackoffOptionsError {}
