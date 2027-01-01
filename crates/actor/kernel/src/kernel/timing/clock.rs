// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The clock that values are stamped with.

mod nano_clock;

use core::time::Duration;

pub(crate) use nano_clock::NanoClock;

/// Tells the time in nanoseconds, to measure how long something has been so.
///
/// The times may be negative, and turn from the greatest `i64` to the least. Only the
/// difference of two times of one clock has a meaning.
///
/// Mirrors `org.apache.pekko.util.Clock` (`Clock.scala:55-59`). The users of an actor system
/// share the one that its
/// [`ClockExtension`](crate::kernel::actor::scheduler::clock::ClockExtension) keeps.
pub trait Clock: Send + Sync {
  /// Returns the current time.
  fn current_time(&self) -> i64;

  /// Returns the time `duration` before the current one.
  fn earlier_time(&self, duration: Duration) -> i64;
}

/// Returns the nanoseconds of `duration`, as `toNanos` does.
///
/// A `FiniteDuration` has no more of them than the greatest `i64`, so that one stands for
/// every longer duration.
pub(crate) fn to_nanos(duration: Duration) -> i64 {
  i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX)
}
