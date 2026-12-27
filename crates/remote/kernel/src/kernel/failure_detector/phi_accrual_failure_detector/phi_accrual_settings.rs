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

//! Validated configuration for [`super::PhiAccrualFailureDetector`]
//! (`PhiAccrualFailureDetector.scala:68-110`).

use core::time::Duration;

use crate::kernel::failure_detector::FailureDetectorError;

#[cfg(test)]
#[path = "phi_accrual_settings_test.rs"]
mod tests;

/// Validated settings for [`super::PhiAccrualFailureDetector`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PhiAccrualSettings {
  pub(super) threshold: f64,
  pub(super) max_sample_size: usize,
  pub(super) min_std_deviation: Duration,
  pub(super) acceptable_heartbeat_pause: Duration,
  pub(super) first_heartbeat_estimate: Duration,
}

impl PhiAccrualSettings {
  /// Default settings (`threshold = 8.0`, `max_sample_size = 1000`, `min_std_deviation = 100ms`,
  /// `acceptable_heartbeat_pause = 0`, `first_heartbeat_estimate = 1s`).
  #[must_use]
  pub const fn default_settings() -> Self {
    Self {
      threshold: 8.0,
      max_sample_size: 1000,
      min_std_deviation: Duration::from_millis(100),
      acceptable_heartbeat_pause: Duration::ZERO,
      first_heartbeat_estimate: Duration::from_secs(1),
    }
  }

  /// Sets the suspicion threshold (`must be > 0`; positive infinity is accepted, matching Pekko).
  ///
  /// # Errors
  ///
  /// Returns [`FailureDetectorError::NonPositiveThreshold`] if `threshold` is NaN, zero, or negative.
  pub fn with_threshold(mut self, threshold: f64) -> Result<Self, FailureDetectorError> {
    if threshold.is_nan() || threshold <= 0.0 {
      return Err(FailureDetectorError::NonPositiveThreshold);
    }
    self.threshold = threshold;
    Ok(self)
  }

  /// Sets the maximum sample window size (`must be >= 1`).
  ///
  /// # Errors
  ///
  /// Returns [`FailureDetectorError::ZeroMaxSampleSize`] if `max_sample_size` is zero.
  pub const fn with_max_sample_size(mut self, max_sample_size: usize) -> Result<Self, FailureDetectorError> {
    if max_sample_size == 0 {
      return Err(FailureDetectorError::ZeroMaxSampleSize);
    }
    self.max_sample_size = max_sample_size;
    Ok(self)
  }

  /// Sets the minimum standard deviation floor (`must be > 0`).
  ///
  /// # Errors
  ///
  /// Returns [`FailureDetectorError::NonPositiveMinStdDeviation`] if `min_std_deviation` is zero.
  pub const fn with_min_std_deviation(mut self, min_std_deviation: Duration) -> Result<Self, FailureDetectorError> {
    if min_std_deviation.is_zero() {
      return Err(FailureDetectorError::NonPositiveMinStdDeviation);
    }
    self.min_std_deviation = min_std_deviation;
    Ok(self)
  }

  /// Sets the acceptable heartbeat pause margin (`>= 0`).
  #[must_use]
  pub const fn with_acceptable_heartbeat_pause(mut self, acceptable_heartbeat_pause: Duration) -> Self {
    self.acceptable_heartbeat_pause = acceptable_heartbeat_pause;
    self
  }

  /// Sets the initial heartbeat interval estimate (`must be > 0`).
  ///
  /// # Errors
  ///
  /// Returns [`FailureDetectorError::NonPositiveFirstHeartbeatEstimate`] if `estimate` is zero.
  pub const fn with_first_heartbeat_estimate(mut self, estimate: Duration) -> Result<Self, FailureDetectorError> {
    if estimate.is_zero() {
      return Err(FailureDetectorError::NonPositiveFirstHeartbeatEstimate);
    }
    self.first_heartbeat_estimate = estimate;
    Ok(self)
  }
}

impl Default for PhiAccrualSettings {
  fn default() -> Self {
    Self::default_settings()
  }
}
