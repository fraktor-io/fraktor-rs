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

//! Snapshot of the latest metrics check of `DefaultOptimalSizeExploringResizer`.

use core::time::Duration;

use super::UnderUtilizationStreak;

/// Metrics snapshot recorded by `DefaultOptimalSizeExploringResizer::report_message_count`.
///
/// Mirrors `OptimalSizeExploringResizer.ResizeRecord`
/// (`routing/OptimalSizeExploringResizer.scala:56-60`). `check_time` is `None`
/// before the first report (the original's `checkTime = 0`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct ResizeRecord {
  underutilization_streak: Option<UnderUtilizationStreak>,
  message_count: u64,
  total_queue_length: u64,
  check_time: Option<Duration>,
}

impl ResizeRecord {
  /// Creates a record with all fields specified.
  #[must_use]
  pub const fn new(
    underutilization_streak: Option<UnderUtilizationStreak>,
    message_count: u64,
    total_queue_length: u64,
    check_time: Option<Duration>,
  ) -> Self {
    Self { underutilization_streak, message_count, total_queue_length, check_time }
  }

  /// Active underutilization streak, or `None` when the pool was fully utilized.
  #[must_use]
  pub const fn underutilization_streak(&self) -> Option<UnderUtilizationStreak> {
    self.underutilization_streak
  }

  /// Message counter observed at the last check.
  #[must_use]
  pub const fn message_count(&self) -> u64 {
    self.message_count
  }

  /// Sum of queued + in-flight messages across all routees at the last check.
  #[must_use]
  pub const fn total_queue_length(&self) -> u64 {
    self.total_queue_length
  }

  /// Monotonic timestamp of the last check, or `None` for empty history.
  #[must_use]
  pub const fn check_time(&self) -> Option<Duration> {
    self.check_time
  }

  /// Returns a copy with `underutilization_streak` replaced.
  #[must_use]
  pub const fn with_underutilization_streak(mut self, streak: Option<UnderUtilizationStreak>) -> Self {
    self.underutilization_streak = streak;
    self
  }

  /// Returns a copy with `message_count` replaced.
  #[must_use]
  pub const fn with_message_count(mut self, message_count: u64) -> Self {
    self.message_count = message_count;
    self
  }

  /// Returns a copy with `total_queue_length` replaced.
  #[must_use]
  pub const fn with_total_queue_length(mut self, total_queue_length: u64) -> Self {
    self.total_queue_length = total_queue_length;
    self
  }

  /// Returns a copy with `check_time` replaced.
  #[must_use]
  pub const fn with_check_time(mut self, check_time: Option<Duration>) -> Self {
    self.check_time = check_time;
    self
  }
}
