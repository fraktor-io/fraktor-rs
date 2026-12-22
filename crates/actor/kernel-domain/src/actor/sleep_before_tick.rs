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

//! How long the scheduler sleeps before its next tick (#2276).

#[cfg(test)]
#[path = "sleep_before_tick_test.rs"]
mod tests;

/// Returns how long to sleep when the next tick is `until_tick_nanos` ahead
/// of the time read from the clock: not at all once the tick is due, and at
/// most `tick_nanos`.
///
/// A wait longer than a tick comes from a time read before another thread
/// moved the wheel.
#[must_use]
pub const fn sleep_before_tick(until_tick_nanos: i64, tick_nanos: i64) -> i64 {
  if until_tick_nanos <= 0 {
    0
  } else if until_tick_nanos > tick_nanos {
    tick_nanos
  } else {
    until_tick_nanos
  }
}
