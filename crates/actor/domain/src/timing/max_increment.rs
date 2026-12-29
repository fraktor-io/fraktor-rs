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

//! How far a clock counts on by itself.

#[cfg(test)]
#[path = "max_increment_test.rs"]
mod tests;

/// The nanoseconds that the calls between two updates may add to a clock.
///
/// Mirrors `maxIncrement` of `ScheduledClock` (`Clock.scala:85`).
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq, Debug))]
pub struct MaxIncrement(i64);

impl MaxIncrement {
  /// What stays free before the next update is due.
  const MARGIN: i64 = 100_000;

  /// The increment for updates that are `interval` nanoseconds apart. It ends 100 microseconds
  /// before the next update, and is zero for a shorter interval.
  #[must_use]
  pub const fn between_updates(interval: i64) -> Self {
    if interval > Self::MARGIN {
      Self(interval - Self::MARGIN)
    } else {
      Self(0)
    }
  }

  /// Whether a clock that was updated to `updated_time` has to stay at `time`.
  ///
  /// The times turn from the greatest `i64` to the least, so their difference wraps around
  /// (`Clock.scala:113`).
  #[must_use]
  pub const fn is_reached(self, time: i64, updated_time: i64) -> bool {
    time.wrapping_sub(updated_time) >= self.0
  }
}
