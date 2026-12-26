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

//! Where the timer wheel of the scheduler files a task (#2276).

#[cfg(test)]
#[path = "wheel_slot_test.rs"]
mod tests;

/// The bucket of the timer wheel that takes a task, and how many ticks the
/// wheel steps before it reaches the task.
///
/// A scheduling call on a wheel moved by hand reads the clock before it takes
/// the wheel's lock. The wheel may have passed the due tick by then
/// ([`is_passed`](Self::is_passed)). Such a task has no bucket to wait in, because
/// the wheel comes to its bucket a turn too late (#3067).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WheelSlot {
  offset: i32,
  bucket: usize,
}

impl WheelSlot {
  /// Returns the slot of a task that is due `delay_ticks` ticks after
  /// `elapsed_nanos`, the time read from the clock, counted from the start of
  /// the wheel. The due time is rounded up to a whole tick, as Pekko's
  /// `checkQueue` does (`LightArrayRevolverScheduler.scala:291-300`).
  ///
  /// `wheel_tick` is the tick the wheel steps next. It wraps around, and so
  /// does the due tick, so their difference holds while it fits in an `i32`.
  /// `wheel_mask` is the number of buckets, a power of two, minus one.
  ///
  /// # Panics
  ///
  /// Panics when `tick_nanos` is zero.
  #[must_use]
  pub const fn for_task(
    elapsed_nanos: i64,
    tick_nanos: i64,
    delay_ticks: i32,
    wheel_tick: i32,
    wheel_mask: usize,
  ) -> Self {
    let tick = tick_nanos as i128;
    let due_nanos = elapsed_nanos as i128 + delay_ticks as i128 * tick;
    let due_tick = ((due_nanos + tick - 1) / tick) as i32;
    Self { offset: due_tick.wrapping_sub(wheel_tick), bucket: Self::bucket_of(due_tick, wheel_mask) }
  }

  /// Returns the bucket the wheel steps at `tick`.
  #[must_use]
  pub const fn bucket_of(tick: i32, wheel_mask: usize) -> usize {
    (tick as usize) & wheel_mask
  }

  /// Returns whether [`for_task`](Self::for_task) has a slot for a task whose
  /// delay of `delay_ticks` starts while the wheel is `behind` ticks behind
  /// the clock.
  ///
  /// The offset of the task then covers the ticks behind as well. It is an
  /// `i32`, which the longest delay of a task fills on its own.
  #[must_use]
  pub const fn reaches(behind: u64, delay_ticks: i32) -> bool {
    behind <= (i32::MAX as i64 - delay_ticks as i64) as u64
  }

  /// Returns whether the wheel has stepped the tick that the task is due at.
  #[must_use]
  pub const fn is_passed(&self) -> bool {
    self.offset < 0
  }

  /// Returns how many ticks the wheel steps before the tick that the task is due
  /// at. It is negative when the wheel has passed that tick.
  #[must_use]
  pub const fn offset(&self) -> i32 {
    self.offset
  }

  /// Returns the bucket that takes the task.
  #[must_use]
  pub const fn bucket(&self) -> usize {
    self.bucket
  }
}
