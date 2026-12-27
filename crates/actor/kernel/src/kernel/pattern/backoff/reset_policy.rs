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

//! Internal reset policy for backoff supervisors.

use core::time::Duration;

use super::BackoffOptionsError;

/// Mirrors `org.apache.pekko.pattern.BackoffReset`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BackoffResetPolicy {
  /// Counter resets only on [`Reset`](crate::kernel::pattern::backoff::Reset).
  Manual,
  /// Counter resets automatically after the child stays up for `Duration`.
  Auto(Duration),
}

impl BackoffResetPolicy {
  /// Checks the backoff options and returns the reset policy they stand for:
  /// `configured`, or an automatic reset after `min_backoff` when none is set
  /// (`BackoffOptions.scala:361`, `:380-388`, `:415`, `:427-435`).
  pub(crate) fn resolve(
    configured: Option<Self>,
    min_backoff: Duration,
    max_backoff: Duration,
    random_factor: f64,
  ) -> Result<Self, BackoffOptionsError> {
    if min_backoff.is_zero() {
      return Err(BackoffOptionsError::ZeroMinBackoff);
    }
    if max_backoff < min_backoff {
      return Err(BackoffOptionsError::MaxBackoffBelowMin { min_backoff, max_backoff });
    }
    if !(0.0..=1.0).contains(&random_factor) {
      return Err(BackoffOptionsError::RandomFactorOutOfRange(random_factor));
    }
    let policy = configured.unwrap_or(Self::Auto(min_backoff));
    match policy {
      | Self::Auto(reset_backoff) if !(min_backoff..=max_backoff).contains(&reset_backoff) => {
        Err(BackoffOptionsError::ResetBackoffOutOfRange { reset_backoff, min_backoff, max_backoff })
      },
      | Self::Auto(_) | Self::Manual => Ok(policy),
    }
  }
}
