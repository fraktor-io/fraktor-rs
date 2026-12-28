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

//! Restart count and reset deadline of `RestartWithBackoffLogic` (`RestartFlow.scala:148-338`).

/// The restarts counted since the reset deadline was last moved.
///
/// Unlike the actor's restart statistics, the window is not a sliding range: the count
/// drops to zero when the reset deadline (`maxRestartsWithin` after the last restart
/// started) is overdue at the moment a termination is judged (`maxRestartsReached`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestartWindow {
  restart_count: i32,
  reset_deadline: i64,
}

impl RestartWindow {
  /// Starts a window with no restarts and the deadline `within_nanos` after `now`.
  #[must_use]
  pub const fn new(now: i64, within_nanos: i64) -> Self {
    Self { restart_count: 0, reset_deadline: now.wrapping_add(within_nanos) }
  }

  /// Returns whether the reset deadline has passed (`resetDeadline.isOverdue()`).
  #[must_use]
  pub const fn is_overdue(self, now: i64) -> bool {
    self.reset_deadline.wrapping_sub(now) < 0
  }

  /// Returns the window after the overdue check and whether `max_restarts` is reached
  /// (`maxRestartsReached`: `restartCount == maxRestarts`).
  #[must_use]
  pub const fn max_restarts_reached(self, now: i64, max_restarts: i32) -> (Self, bool) {
    let count = if self.is_overdue(now) { 0 } else { self.restart_count };
    (Self { restart_count: count, reset_deadline: self.reset_deadline }, count == max_restarts)
  }

  /// Counts the restart a backoff timer was just scheduled for (`scheduleRestartTimer`).
  #[must_use]
  pub const fn schedule_restart(self) -> Self {
    let count = if self.restart_count == i32::MAX { i32::MAX } else { self.restart_count + 1 };
    Self { restart_count: count, reset_deadline: self.reset_deadline }
  }

  /// Moves the reset deadline `within_nanos` after `now` when the graph restarts (`onTimer`).
  #[must_use]
  pub const fn on_restart(self, now: i64, within_nanos: i64) -> Self {
    Self { restart_count: self.restart_count, reset_deadline: now.wrapping_add(within_nanos) }
  }

  /// Returns the number of restarts counted in the window.
  #[must_use]
  pub const fn restart_count(self) -> i32 {
    self.restart_count
  }
}
