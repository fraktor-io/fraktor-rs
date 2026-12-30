// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The time that an expectation of a testkit has left, and what each turn costs of it.

#[cfg(test)]
#[path = "expectation_budget_test.rs"]
mod tests;

/// The time that an expectation has left for its turns. All times are nanoseconds.
///
/// `awaitAssert` looks, sleeps for the interval or for the rest of the time, whichever is shorter,
/// and looks again (`TestKit.scala:329-358`). The actors run beside it there. Here a turn may have to
/// run them itself, so it costs the time it took, but at most one interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpectationBudget {
  left: u64,
  interval: u64,
}

impl ExpectationBudget {
  /// The shortest interval: one millisecond. With a shorter one a long turn would cost next to
  /// nothing.
  pub const LEAST_INTERVAL: u64 = 1_000_000;

  /// The whole of `limit` is left. An interval below [`Self::LEAST_INTERVAL`] is raised to it.
  #[must_use]
  pub const fn new(limit: u64, interval: u64) -> Self {
    if interval < Self::LEAST_INTERVAL {
      Self { left: limit, interval: Self::LEAST_INTERVAL }
    } else {
      Self { left: limit, interval }
    }
  }

  /// Whether the time is up, so that the last look was the final one.
  #[must_use]
  pub const fn is_used_up(self) -> bool {
    self.left == 0
  }

  /// How long to wait for work before the next look, at most.
  #[must_use]
  pub const fn next_wait(self) -> u64 {
    if self.left < self.interval {
      self.left
    } else {
      self.interval
    }
  }

  /// What is left after a turn that took `elapsed`.
  #[must_use]
  pub const fn after_turn(self, elapsed: u64) -> Self {
    let cost = if elapsed < self.interval { elapsed } else { self.interval };
    Self { left: self.left.saturating_sub(cost), interval: self.interval }
  }
}
