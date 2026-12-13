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

//! The restart history of one child, used by a time-windowed strategy.

use core::time::Duration;

use crate::supervision::RetryLimit;

#[cfg(test)]
#[path = "restart_history_test.rs"]
mod tests;

/// Counts a child's restart requests and remembers the start of the time
/// window they fall in.
///
/// Mirrors `org.apache.pekko.actor.ChildRestartStats` for the parts a
/// time-windowed strategy reads: the number of restarts already granted and
/// the monotonic instant the current window opened at. The history belongs to
/// one child for its whole life, so a restart keeps the same history and a
/// window that has expired starts over, as Pekko's does. The owner supplies
/// the monotonic time so the kernel never reads a platform clock.
#[derive(Clone, Copy)]
pub struct RestartHistory {
  count: u32,
  window_start: Option<Duration>,
}

impl RestartHistory {
  /// Creates an empty history, as a freshly started child has.
  pub fn new() -> Self {
    Self { count: 0, window_start: None }
  }

  /// Records one plain restart request with no time window.
  ///
  /// Mirrors the `(Some(retries), None)` branch of
  /// `ChildRestartStats.requestRestartPermission`: the request always counts,
  /// and the caller compares the count against the limit.
  pub fn record_plain(&mut self) {
    self.count = self.count.saturating_add(1);
  }

  /// Returns the number of restart requests recorded in the current window.
  pub fn count(&self) -> u32 {
    self.count
  }

  /// Returns the monotonic instant the current window opened at, or `None`
  /// before a time-windowed request opened one.
  pub fn window_start(&self) -> Option<Duration> {
    self.window_start
  }

  /// Answers whether one more restart is allowed and updates the history.
  ///
  /// Mirrors all four branches of `ChildRestartStats.requestRestartPermission`:
  /// a zero limit denies at once; an omitted limit with no window permits
  /// without updating the history; a finite limit with no window increments
  /// the count and compares against the limit; and a finite window opens at
  /// `now` the first time (defaulting an omitted limit to one), allows
  /// restarts while `now` is at most `window` past the start (the boundary
  /// counts), and otherwise closes the window and opens a new one with a count
  /// of one, which always allows the next restart.
  pub fn request_permission(&mut self, limit: RetryLimit, window: Option<Duration>, now: Duration) -> bool {
    if limit.forbids_restart() {
      return false;
    }
    match window {
      | None if limit.is_unlimited() => true,
      | None => {
        self.record_plain();
        limit.permits(self.count)
      },
      | Some(window) => self.retries_in_window_okay(limit.for_window(), window, now),
    }
  }

  /// Applies Pekko's simple window algorithm for a bounded time range.
  fn retries_in_window_okay(&mut self, limit: RetryLimit, window: Duration, now: Duration) -> bool {
    let retries_done = self.count.saturating_add(1);
    let window_start = match self.window_start {
      | Some(start) => start,
      | None => {
        self.window_start = Some(now);
        now
      },
    };
    let inside_window = now.saturating_sub(window_start) <= window;
    if inside_window {
      self.count = retries_done;
      limit.permits(retries_done)
    } else {
      self.count = 1;
      self.window_start = Some(now);
      true
    }
  }
}

impl Default for RestartHistory {
  fn default() -> Self {
    Self::new()
  }
}
