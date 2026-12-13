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

//! Underutilization streak state recorded by `DefaultOptimalSizeExploringResizer`.

use core::time::Duration;

use fraktor_actor_kernel_domain::routing::UnderutilizationSnapshot;

/// Records when a pool stopped being fully utilized and the highest number of
/// busy routees observed during that streak.
///
/// Mirrors `OptimalSizeExploringResizer.UnderUtilizationStreak`
/// (`routing/OptimalSizeExploringResizer.scala:51`), using monotonic elapsed
/// [`Duration`] instead of `LocalDateTime` so the kernel stays `no_std`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct UnderUtilizationStreak {
  start: Duration,
  highest_utilization: u32,
}

impl UnderUtilizationStreak {
  /// Creates a streak starting at `start` with `highest_utilization` busy routees.
  #[must_use]
  pub const fn new(start: Duration, highest_utilization: u32) -> Self {
    Self { start, highest_utilization }
  }

  /// Monotonic timestamp when this underutilization streak started.
  #[must_use]
  pub const fn start(&self) -> Duration {
    self.start
  }

  /// Highest number of busy routees observed during this streak.
  #[must_use]
  pub const fn highest_utilization(&self) -> u32 {
    self.highest_utilization
  }

  pub(crate) fn to_snapshot(self) -> UnderutilizationSnapshot {
    UnderutilizationSnapshot::new(duration_to_nanos(self.start), self.highest_utilization)
  }

  pub(crate) fn from_snapshot(snapshot: UnderutilizationSnapshot) -> Self {
    Self { start: Duration::from_nanos(snapshot.start_nanos()), highest_utilization: snapshot.highest_utilization() }
  }
}

fn duration_to_nanos(duration: Duration) -> u64 {
  u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
