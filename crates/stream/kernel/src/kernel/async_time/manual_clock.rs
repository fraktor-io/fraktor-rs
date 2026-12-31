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

//! A clock advanced by hand, for deterministic runs of the timed stages.

use core::time::Duration;

use fraktor_actor_kernel::kernel::sync::SharedU64;
use fraktor_actor_port::Clock;
use portable_atomic::Ordering;

#[cfg(test)]
#[path = "manual_clock_test.rs"]
mod tests;

/// A monotonic [`Clock`] that moves only when [`advance`](Self::advance) is called.
///
/// Pass it to [`SharedClock::new`](super::SharedClock::new) to drive the timers and token
/// buckets of a stream by hand, as Pekko's tests do with a dilated wall clock.
pub struct ManualClock {
  nanos: SharedU64,
}

impl ManualClock {
  /// Creates a clock that reads `start`.
  #[must_use]
  pub const fn new(start: Duration) -> Self {
    Self { nanos: SharedU64::new(start.as_nanos() as u64) }
  }

  /// Returns the time the clock reads.
  #[must_use]
  pub fn now(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::SeqCst))
  }

  /// Moves the clock forward by `by`, saturating at `u64::MAX` nanoseconds.
  ///
  /// When several contexts advance the clock at the same time, it moves by the sum of their steps.
  pub fn advance(&self, by: Duration) {
    let step = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
    // The closure always gives a value, so the step is always taken.
    match self.nanos.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |previous| Some(previous.saturating_add(step))) {
      | Ok(_) | Err(_) => {},
    }
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    self.now()
  }
}
