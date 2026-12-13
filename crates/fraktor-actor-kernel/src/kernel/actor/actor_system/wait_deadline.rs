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

//! The limit of one blocking wait, measured on the execution host's wait
//! clock, and the loop that drives a system until a wait completes.

use core::time::Duration;

use fraktor_actor_port::{execution_host, WakeSignal};

#[cfg(test)]
#[path = "wait_deadline_test.rs"]
mod tests;

/// How long a wait that found no work sleeps before it tries again.
const IDLE_WAIT: Duration = Duration::from_millis(1);

/// The longest single sleep of a wait; it checks its limit and sleeps again
/// after. A signal on a clock with a range, such as `Instant`, cannot take a
/// sleep as long as any limit.
const LONGEST_SLEEP: Duration = Duration::from_secs(1);

/// The limit of one blocking wait.
///
/// The limit is measured on the host's wait clock (`ExecutionHost::wait_time`)
/// and on nothing else: a boundary's `monotonic_time` and a clock a test
/// advances by hand cannot end a wait (design §2.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WaitDeadline {
  /// The wait ends when the wait clock reaches this reading.
  At(Duration),
  /// The limit is too long to measure, so the wait has none.
  Unbounded,
  /// The host has no wait clock, so the limit cannot be measured. It counts
  /// as passed at once: the wait answers what it has, without driving or
  /// sleeping.
  NoClock,
}

impl WaitDeadline {
  /// The limit `max` from now.
  pub(crate) fn after(max: Duration) -> Self {
    Self::from_reading(execution_host().wait_time(), max)
  }

  /// The limit `max` from the wait clock's reading `now`, `None` when the host
  /// has no wait clock.
  pub(crate) fn from_reading(now: Option<Duration>, max: Duration) -> Self {
    match now {
      | Some(now) => now.checked_add(max).map_or(Self::Unbounded, Self::At),
      | None => Self::NoClock,
    }
  }

  /// The wait clock's reading at the limit: the largest reading for a limit
  /// too long to measure, and zero on a host without a clock, where the limit
  /// has passed at once.
  pub(crate) const fn reading(self) -> Duration {
    match self {
      | Self::At(deadline) => deadline,
      | Self::Unbounded => Duration::MAX,
      | Self::NoClock => Duration::ZERO,
    }
  }

  /// Returns whether the limit has passed.
  pub(crate) fn passed(self) -> bool {
    self.passed_at(execution_host().wait_time())
  }

  /// Returns whether the limit has passed at the wait clock's reading `now`.
  fn passed_at(self, now: Option<Duration>) -> bool {
    match self {
      | Self::At(deadline) => now.is_none_or(|now| now >= deadline),
      | Self::Unbounded => false,
      | Self::NoClock => true,
    }
  }

  /// Calls `step` until `completed` holds or the limit passes, and returns
  /// whether the wait completed.
  ///
  /// A step that finds no work is followed by a sleep of at most a
  /// millisecond on a signal of the wait's own, which nothing else raises, so
  /// the wait does not take a wake that belongs to the system's driver. A host
  /// without a signal does not sleep.
  pub(crate) fn drive(self, mut step: impl FnMut() -> bool, mut completed: impl FnMut() -> bool) -> bool {
    let signal = execution_host().new_wait_signal();
    loop {
      if completed() {
        return true;
      }
      if self.passed() {
        return completed();
      }
      if !step() {
        self.pause(signal.as_deref(), IDLE_WAIT);
      }
    }
  }

  /// Sleeps on `signal` until it is raised, for at most `cap`, at most a
  /// second, and never past the limit. A host without a signal does not
  /// sleep.
  pub(crate) fn pause(self, signal: Option<&dyn WakeSignal>, cap: Duration) {
    let Some(signal) = signal else {
      return;
    };
    let left = match (self, execution_host().wait_time()) {
      | (Self::At(deadline), Some(now)) => deadline.saturating_sub(now),
      | (Self::Unbounded, _) => LONGEST_SLEEP,
      | _ => return,
    };
    signal.wait(left.min(cap).min(LONGEST_SLEEP));
  }
}
