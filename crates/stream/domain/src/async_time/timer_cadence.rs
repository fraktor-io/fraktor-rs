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

//! Rescheduling cadence of a [`TimerSlot`](super::TimerSlot) (`GraphStage.scala:1999-2084`,
//! `Scheduler.scala:267-306`).

#[cfg(test)]
#[path = "timer_cadence_test.rs"]
mod tests;

/// How a stage timer computes its next deadline after firing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerCadence {
  /// Fires once (`scheduleOnce`, `GraphStage.scala:1999-2006`).
  Once,
  /// Reschedules `interval_nanos` after the delivery time `now` (`scheduleWithFixedDelay`,
  /// `GraphStage.scala:2024-2036`).
  FixedDelay {
    /// Positive delay in nanoseconds between firing and the next deadline.
    interval_nanos: i64,
  },
  /// Reschedules `interval_nanos` after the previous scheduled deadline (`scheduleAtFixedRate`,
  /// `GraphStage.scala:2058-2070`, `Scheduler.scala:267-283`).
  FixedRate {
    /// Positive period in nanoseconds between successive scheduled deadlines.
    interval_nanos: i64,
  },
}

impl TimerCadence {
  /// Returns `None` for a nonpositive delay (`LightArrayRevolverScheduler.scala:127-128,242-246`).
  #[must_use]
  pub const fn fixed_delay(interval_nanos: i64) -> Option<Self> {
    if interval_nanos <= 0 {
      None
    } else {
      Some(Self::FixedDelay { interval_nanos })
    }
  }

  /// Returns `None` for a nonpositive period (`LightArrayRevolverScheduler.scala:143-146,242-246`).
  #[must_use]
  pub const fn fixed_rate(interval_nanos: i64) -> Option<Self> {
    if interval_nanos <= 0 {
      None
    } else {
      Some(Self::FixedRate { interval_nanos })
    }
  }

  /// Returns whether this cadence repeats after firing (`TimerSlot::schedule(repeating)`).
  #[must_use]
  pub const fn is_repeating(self) -> bool {
    !matches!(self, Self::Once)
  }

  /// Computes the next deadline on the wrapping nanosecond clock after a firing scheduled for
  /// `scheduled_deadline` is taken at `now`, or `None` for a single-shot timer.
  #[must_use]
  pub const fn next_deadline(self, scheduled_deadline: i64, now: i64) -> Option<i64> {
    match self {
      | Self::Once => None,
      | Self::FixedDelay { interval_nanos } => Some(now.wrapping_add(interval_nanos)),
      | Self::FixedRate { interval_nanos } => Some(scheduled_deadline.wrapping_add(interval_nanos)),
    }
  }
}
