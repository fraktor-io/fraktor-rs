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

//! Pure integer snapshot of an underutilization streak.

/// Tracks when an underutilization streak started (in monotonic nanoseconds)
/// and the highest number of busy routees observed during the streak.
///
/// Mirrors `OptimalSizeExploringResizer.UnderUtilizationStreak`
/// (`routing/OptimalSizeExploringResizer.scala:51`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct UnderutilizationSnapshot {
  start_nanos: u64,
  highest_utilization: u32,
}

impl UnderutilizationSnapshot {
  /// Creates a snapshot with `start_nanos` and `highest_utilization`.
  #[must_use]
  pub const fn new(start_nanos: u64, highest_utilization: u32) -> Self {
    Self { start_nanos, highest_utilization }
  }

  /// Monotonic nanosecond timestamp when the streak began.
  #[must_use]
  pub const fn start_nanos(&self) -> u64 {
    self.start_nanos
  }

  /// Highest count of busy routees seen during the streak.
  #[must_use]
  pub const fn highest_utilization(&self) -> u32 {
    self.highest_utilization
  }
}
