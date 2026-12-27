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

//! Bounded FIFO window of heartbeat inter-arrival intervals
//! (`PhiAccrualFailureDetector.scala:230-295`).

use alloc::collections::VecDeque;

use crate::kernel::failure_detector::FailureDetectorError;

/// Holds the bounded FIFO heartbeat interval history and running sums for one node
/// (`HeartbeatHistory`, `PhiAccrualFailureDetector.scala:254-295`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatHistory {
  max_sample_size: usize,
  intervals: VecDeque<u64>,
  interval_sum: u128,
  squared_interval_sum: u128,
}

impl HeartbeatHistory {
  /// Creates an empty history capped at `max_sample_size` samples.
  ///
  /// # Errors
  ///
  /// Returns [`FailureDetectorError::ZeroMaxSampleSize`] if `max_sample_size` is zero.
  ///
  /// # Panics
  ///
  /// Panics if a buffer of `max_sample_size` samples exceeds `isize::MAX` bytes, because the full
  /// buffer is reserved up front.
  pub fn new(max_sample_size: usize) -> Result<Self, FailureDetectorError> {
    if max_sample_size == 0 {
      return Err(FailureDetectorError::ZeroMaxSampleSize);
    }
    let intervals = VecDeque::with_capacity(max_sample_size);
    Ok(Self { max_sample_size, intervals, interval_sum: 0, squared_interval_sum: 0 })
  }

  /// Recorded inter-arrival intervals in FIFO order (oldest first).
  #[must_use]
  pub const fn intervals(&self) -> &VecDeque<u64> {
    &self.intervals
  }

  /// Arithmetic mean of the recorded intervals in milliseconds.
  #[must_use]
  pub fn mean(&self) -> f64 {
    if self.intervals.is_empty() {
      0.0
    } else {
      self.interval_sum as f64 / self.intervals.len() as f64
    }
  }

  /// Population variance of the recorded intervals.
  #[must_use]
  pub fn variance(&self) -> f64 {
    if self.intervals.is_empty() {
      return 0.0;
    }
    let mean = self.mean();
    ((self.squared_interval_sum as f64 / self.intervals.len() as f64) - (mean * mean)).max(0.0)
  }

  /// Population standard deviation of the recorded intervals.
  #[must_use]
  pub fn std_deviation(&self) -> f64 {
    sqrt_f64(self.variance())
  }

  /// Appends a new interval, evicting the oldest interval when at `max_sample_size`.
  pub fn push(&mut self, interval_ms: u64) {
    if self.intervals.len() >= self.max_sample_size {
      if let Some(oldest) = self.intervals.pop_front() {
        let oldest_u128 = u128::from(oldest);
        self.interval_sum -= oldest_u128;
        self.squared_interval_sum -= oldest_u128 * oldest_u128;
      }
    }
    let sample = u128::from(interval_ms);
    self.intervals.push_back(interval_ms);
    self.interval_sum += sample;
    self.squared_interval_sum += sample * sample;
  }
}

pub(super) fn sqrt_f64(value: f64) -> f64 {
  if value < 0.0 || value.is_nan() {
    return f64::NAN;
  }
  if value == 0.0 || value.is_infinite() {
    return value;
  }
  let mut guess = f64::from_bits((value.to_bits() >> 1) + (0x3ff0_0000_0000_0000_u64 >> 1));
  for _ in 0..7 {
    guess = 0.5 * (guess + value / guess);
  }
  guess
}
