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

//! Pure domain judgments of `DefaultOptimalSizeExploringResizer`.

use super::{OptimalResizerAction, ResizerBounds, UnderutilizationSnapshot};

/// Pure integer and state-transition judgments for `DefaultOptimalSizeExploringResizer`.
///
/// Mirrors `org.apache.pekko.routing.DefaultOptimalSizeExploringResizer`
/// (`routing/OptimalSizeExploringResizer.scala:204-315`) for schedule checks,
/// underutilization streak updates, performance-recording guards, downsize/explore/optimize
/// step selection, and pool-size clamping.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct OptimalResizerPolicy {
  lower_bound: u32,
  upper_bound: u32,
  action_interval_nanos: u64,
  downsize_after_nanos: u64,
}

impl OptimalResizerPolicy {
  /// Creates a policy with bounds and timing intervals in nanoseconds.
  #[must_use]
  pub const fn new(lower_bound: u32, upper_bound: u32, action_interval_nanos: u64, downsize_after_nanos: u64) -> Self {
    Self { lower_bound, upper_bound, action_interval_nanos, downsize_after_nanos }
  }

  /// The lower bound of the pool size.
  #[must_use]
  pub const fn lower_bound(&self) -> u32 {
    self.lower_bound
  }

  /// The upper bound of the pool size.
  #[must_use]
  pub const fn upper_bound(&self) -> u32 {
    self.upper_bound
  }

  /// The minimum interval between resize attempts, in nanoseconds.
  #[must_use]
  pub const fn action_interval_nanos(&self) -> u64 {
    self.action_interval_nanos
  }

  /// The underutilization duration before downsizing, in nanoseconds.
  #[must_use]
  pub const fn downsize_after_nanos(&self) -> u64 {
    self.downsize_after_nanos
  }

  /// Whether a resize is due at `now_nanos` given the previous `check_time_nanos`.
  ///
  /// Mirrors `DefaultOptimalSizeExploringResizer.isTimeForResize`:
  /// true with empty history (`None`), otherwise true when strictly more than
  /// `action_interval_nanos` has elapsed since `last`.
  #[must_use]
  pub fn is_time_for_resize(&self, check_time_nanos: Option<u64>, now_nanos: u64) -> bool {
    match check_time_nanos {
      | None => true,
      | Some(last) => {
        if now_nanos > last {
          now_nanos - last > self.action_interval_nanos
        } else {
          false
        }
      },
    }
  }

  /// Updates the underutilization streak for a check at `now_nanos`.
  ///
  /// Clears the streak when `utilized == current_size`; otherwise preserves the
  /// original start timestamp and retains the maximum `highest_utilization`.
  #[must_use]
  pub fn next_underutilization_streak(
    prev: Option<UnderutilizationSnapshot>,
    now_nanos: u64,
    utilized: u32,
    current_size: u32,
  ) -> Option<UnderutilizationSnapshot> {
    if utilized == current_size {
      None
    } else {
      match prev {
        | None => Some(UnderutilizationSnapshot::new(now_nanos, utilized)),
        | Some(streak) => {
          let highest = if utilized > streak.highest_utilization() { utilized } else { streak.highest_utilization() };
          Some(UnderutilizationSnapshot::new(streak.start_nanos(), highest))
        },
      }
    }
  }

  /// Computes the positive number of messages processed between two checks.
  ///
  /// Mirrors `totalProcessed = (prevQueue - curQueue) + (messageCounter - prevMessageCount)`.
  /// Returns `None` when `totalProcessed <= 0`.
  #[must_use]
  pub fn processed_messages(
    prev_message_count: u64,
    message_counter: u64,
    prev_total_queue: u64,
    total_queue: u64,
  ) -> Option<u64> {
    let lhs = message_counter.saturating_add(prev_total_queue);
    let rhs = prev_message_count.saturating_add(total_queue);
    if lhs > rhs {
      Some(lhs - rhs)
    } else {
      None
    }
  }

  /// Whether a throughput sample should be recorded into `performance_log`.
  ///
  /// Mirrors `fullyUtilized && record.underutilizationStreak.isEmpty && record.checkTime > 0 &&
  /// totalProcessed > 0`.
  #[must_use]
  pub fn should_record_performance(
    fully_utilized: bool,
    had_underutilization_streak: bool,
    has_check_time: bool,
    processed: Option<u64>,
  ) -> bool {
    if fully_utilized && !had_underutilization_streak && has_check_time {
      match processed {
        | Some(count) => count > 0,
        | None => false,
      }
    } else {
      false
    }
  }

  /// Whether the underutilization streak has lasted strictly longer than `downsize_after_nanos`.
  #[must_use]
  pub fn should_downsize(&self, streak: Option<UnderutilizationSnapshot>, now_nanos: u64) -> bool {
    match streak {
      | None => false,
      | Some(s) => {
        let start = s.start_nanos();
        if now_nanos > start {
          now_nanos - start > self.downsize_after_nanos
        } else {
          false
        }
      },
    }
  }

  /// Chooses the resize strategy according to Pekko's branch priority.
  #[must_use]
  pub fn select_action(
    &self,
    streak: Option<UnderutilizationSnapshot>,
    now_nanos: u64,
    perf_log_empty: bool,
    stop_exploring: bool,
    choose_explore: bool,
  ) -> OptimalResizerAction {
    if self.should_downsize(streak, now_nanos) {
      OptimalResizerAction::Downsize
    } else if perf_log_empty || streak.is_some() {
      OptimalResizerAction::NoChange
    } else if !stop_exploring && choose_explore {
      OptimalResizerAction::Explore
    } else {
      OptimalResizerAction::Optimize
    }
  }

  /// Downsize delta: `min(downsize_to - current_size, 0)`, never growing the pool.
  #[must_use]
  pub fn downsize_delta(current_size: i32, downsize_to: i32) -> i32 {
    if downsize_to < current_size {
      downsize_to - current_size
    } else {
      0
    }
  }

  /// Half-step movement toward `optimal_size`.
  ///
  /// Mirrors `val movement = (optimalSize - currentSize) / 2.0; if (movement < 0) floor else ceil`,
  /// computed as `(diff / 2) + (diff % 2)` so `diff == i32::MAX` never overflows.
  #[must_use]
  pub fn optimize_movement(current_size: i32, optimal_size: i32) -> i32 {
    let diff = optimal_size - current_size;
    (diff / 2) + (diff % 2)
  }

  /// Signed exploration step of magnitude at least 1.
  #[must_use]
  pub fn explore_delta(sampled_step: i32, scale_down: bool) -> i32 {
    let change = if sampled_step < 1 { 1 } else { sampled_step };
    if scale_down {
      -change
    } else {
      change
    }
  }

  /// Clamps a proposed pool size to `[lower_bound, upper_bound]`.
  #[must_use]
  pub fn clamp_size(&self, proposed_size: i32) -> i32 {
    ResizerBounds::new(self.lower_bound, self.upper_bound, 1).clamp_size(proposed_size)
  }

  /// Clamps a proposed delta from `current_size` to `[lower_bound, upper_bound]`.
  #[must_use]
  pub fn clamp_delta(&self, current_size: i32, proposed_delta: i32) -> i32 {
    ResizerBounds::new(self.lower_bound, self.upper_bound, 1).clamp_delta(current_size, proposed_delta)
  }
}
