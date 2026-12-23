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

//! The time a task of the timer wheel is due at.

use core::time::Duration;

#[cfg(test)]
#[path = "wheel_due_test.rs"]
mod tests;

/// A due time, counted from the start of the wheel, that the wheel can hold.
///
/// The wheel counts the ticks up to a task in an `i32`. A time further away
/// would wrap around and come at once, so it has no value of this type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WheelDue(i64);

impl WheelDue {
  /// Returns the time `delay` after `elapsed_nanos`, the present time counted
  /// from the start of the wheel, or `None` when it is too far away.
  ///
  /// The longest delay a scheduler accepts still fits when it is counted from
  /// the next tick boundary, as the wheel counts it.
  pub(crate) const fn after(elapsed_nanos: i64, delay: Duration, tick_duration: Duration) -> Option<Self> {
    let tick = tick_duration.as_nanos() as i128;
    let due = elapsed_nanos as i128 + delay.as_nanos() as i128;
    let due_tick = -(-due).div_euclid(tick);
    // The wheel files a task once it has stepped the ticks that have begun.
    let next_tick = (elapsed_nanos as i128).div_euclid(tick) + 1;
    if due_tick - next_tick > i32::MAX as i128 || due > i64::MAX as i128 {
      None
    } else {
      Some(Self(due as i64))
    }
  }

  /// Returns the due time in nanoseconds.
  pub(crate) const fn nanos(self) -> i64 {
    self.0
  }
}
