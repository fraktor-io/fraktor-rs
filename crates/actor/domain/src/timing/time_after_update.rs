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

//! The time of a clock after an update.

#[cfg(test)]
#[path = "time_after_update_test.rs"]
mod tests;

/// Returns the time that an update gives a clock at `current` when the real time is `now`.
///
/// The time never goes back. It stays when the real time is behind it. Both are nanoseconds
/// that turn from the greatest `i64` to the least, so `now` is behind when the difference is
/// negative, and not when `now` is the smaller number.
///
/// Mirrors `newTime` of `ScheduledClock.update` (`Clock.scala:95-97`).
#[must_use]
pub const fn time_after_update(current: i64, now: i64) -> i64 {
  if now.wrapping_sub(current) >= 0 {
    now
  } else {
    current
  }
}
