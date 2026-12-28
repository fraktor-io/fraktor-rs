// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pure sliding-window restart counter state and decision (`RestartCounter.scala:32-61`).

#[cfg(test)]
#[path = "restart_window_test.rs"]
mod tests;

/// Pure value object holding a sliding restart-count window (`RestartCounter.scala:26,32-61`).
///
/// The pure step `(max_restarts, timeout_nanos, count, deadline_nanos, now_nanos) ->
/// (count', deadline_nanos', allowed)` matches `RestartCounter.restart()`:
/// - While `now_nanos <= deadline_nanos` (`deadline.hasTimeLeft()`, :52, which is true at the
///   deadline itself), increments `count` and keeps `deadline_nanos`. `count` is an `Int` (:26), so
///   it wraps from `i32::MAX` to `i32::MIN` (:53).
/// - Otherwise resets `count` to `1` and sets `deadline_nanos` to
///   `now_nanos.saturating_add(timeout_nanos)`.
/// - Returns `allowed = count' <= max_restarts` (:58). A wrapped count allows restarts again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestartWindow {
  max_restarts: i32,
  timeout_nanos: u64,
  count: i32,
  deadline_nanos: u64,
}

impl RestartWindow {
  /// Constructs a fresh window with zero restarts and initial deadline
  /// `now_nanos.saturating_add(timeout_nanos)` (`RestartCounter.scala:35`).
  #[must_use]
  pub const fn new(max_restarts: i32, timeout_nanos: u64, now_nanos: u64) -> Self {
    Self { max_restarts, timeout_nanos, count: 0, deadline_nanos: now_nanos.saturating_add(timeout_nanos) }
  }

  /// Maximum number of restarts allowed within one timeout window.
  #[must_use]
  pub const fn max_restarts(&self) -> i32 {
    self.max_restarts
  }

  /// Length of the sliding timeout window in nanoseconds.
  #[must_use]
  pub const fn timeout_nanos(&self) -> u64 {
    self.timeout_nanos
  }

  /// Current number of restarts recorded in the window (`RestartCounter.scala:40`).
  #[must_use]
  pub const fn count(&self) -> i32 {
    self.count
  }

  /// Monotonic deadline timestamp in nanoseconds for the active window.
  #[must_use]
  pub const fn deadline_nanos(&self) -> u64 {
    self.deadline_nanos
  }

  /// Records a restart at `now_nanos`, returning the next window state and whether the restart
  /// is within `max_restarts` (`RestartCounter.scala:48-61`).
  #[must_use]
  pub const fn record_restart(&self, now_nanos: u64) -> (Self, bool) {
    let (count, deadline_nanos) = if now_nanos <= self.deadline_nanos {
      (self.count.wrapping_add(1), self.deadline_nanos)
    } else {
      (1, now_nanos.saturating_add(self.timeout_nanos))
    };
    let allowed = count <= self.max_restarts;
    let next = Self { max_restarts: self.max_restarts, timeout_nanos: self.timeout_nanos, count, deadline_nanos };
    (next, allowed)
  }
}
