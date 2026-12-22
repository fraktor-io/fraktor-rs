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

//! Deadline of the idle timeout and keep-alive operators (`Timers.scala:96-125,238-305`).

/// The next deadline of an idle-style timer, on the wrapping nanosecond clock.
///
/// Pekko keeps `nextDeadline: Long` and compares `nextDeadline - System.nanoTime < 0`
/// with wrapping `Long` arithmetic, so only the difference of two readings matters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdleDeadline {
  next_deadline: i64,
}

impl IdleDeadline {
  /// Starts the deadline `timeout_nanos` after `now` (`preStart`).
  #[must_use]
  pub const fn start(now: i64, timeout_nanos: i64) -> Self {
    Self { next_deadline: now.wrapping_add(timeout_nanos) }
  }

  /// Moves the deadline `timeout_nanos` after `now` on activity (`onPush`).
  #[must_use]
  pub const fn on_activity(self, now: i64, timeout_nanos: i64) -> Self {
    Self::start(now, timeout_nanos)
  }

  /// Returns whether the deadline has passed at `now` (`nextDeadline - now < 0`).
  #[must_use]
  pub const fn is_expired(self, now: i64) -> bool {
    self.next_deadline.wrapping_sub(now) < 0
  }

  /// Returns the deadline.
  #[must_use]
  pub const fn next_deadline(self) -> i64 {
    self.next_deadline
  }
}
