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

//! Monotonic clock wrapper with continuity correction for
//! [`LightArrayRevolverScheduler`](super::super::LightArrayRevolverScheduler).

use alloc::boxed::Box;
use core::time::Duration;

use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::Clock;

#[cfg(test)]
#[path = "scheduler_clock_test.rs"]
mod tests;

#[derive(Clone, Copy)]
struct ClockCorrection(i64);

impl ClockCorrection {
  const ZERO: Self = Self(0);

  fn between(previous_now: Duration, installed_now: Duration) -> Self {
    Self((previous_now.as_nanos() as i64).wrapping_sub(installed_now.as_nanos() as i64))
  }

  fn compose(self, shift: Self) -> Self {
    Self(self.0.wrapping_add(shift.0))
  }

  fn apply(self, now: Duration) -> i64 {
    (now.as_nanos() as i64).wrapping_add(self.0)
  }
}

#[derive(Clone)]
struct InstalledClock {
  clock: Arc<dyn Clock>,
  correction: ClockCorrection,
}

/// The clock a scheduler reads until one is installed.
#[derive(Clone)]
enum ClockBase {
  Standalone(Arc<dyn Clock>),
  System(Arc<dyn ShardBoundary>),
}

/// The scheduler's clock: an installed clock, with the correction that keeps
/// the scheduler's time continuous, or else its base.
#[derive(Clone)]
pub(crate) struct SchedulerClock {
  base: ClockBase,
  installed: Arc<LockCell<Option<InstalledClock>>>,
}

impl Clock for SchedulerClock {
  fn monotonic(&self) -> Duration {
    let (now, correction) = self.sample();
    Duration::from_nanos(correction.apply(now) as u64)
  }
}

impl SchedulerClock {
  fn new(base: ClockBase) -> Self {
    Self { base, installed: Arc::new(LockCell::new(SpinLockFactory.new_lock(), "SchedulerClock::installed", None)) }
  }

  /// Creates a scheduler clock backed by a standalone [`Clock`].
  pub(crate) fn standalone(clock: Arc<dyn Clock>) -> Self {
    Self::new(ClockBase::Standalone(clock))
  }

  /// Creates a scheduler clock backed by an actor system's [`ShardBoundary`].
  pub(crate) fn system(boundary: Arc<dyn ShardBoundary>) -> Self {
    Self::new(ClockBase::System(boundary))
  }

  /// Returns whether this clock is backed by an actor system boundary.
  pub(crate) fn is_system(&self) -> bool {
    matches!(self.base, ClockBase::System(_))
  }

  fn sample(&self) -> (Duration, ClockCorrection) {
    let sample = self.installed.with(|installed| installed.clone());
    match sample {
      | Some(sample) => (sample.clock.monotonic(), sample.correction),
      | None => (self.base_now(), ClockCorrection::ZERO),
    }
  }

  /// Reads the current uncorrected clock sample in nanoseconds.
  pub(crate) fn sample_nanos(&self) -> i64 {
    self.sample().0.as_nanos() as i64
  }

  /// Reads the current continuity-corrected clock sample in nanoseconds.
  pub(crate) fn corrected_nanos(&self) -> i64 {
    let (now, correction) = self.sample();
    correction.apply(now)
  }

  /// Reads the base monotonic clock without any installed replacement.
  pub(crate) fn base_now(&self) -> Duration {
    match &self.base {
      | ClockBase::Standalone(clock) => clock.monotonic(),
      | ClockBase::System(boundary) => boundary.monotonic_time().unwrap_or(Duration::ZERO),
    }
  }

  /// Replaces the installed clock while preserving continuity across the switch.
  pub(crate) fn replace(
    &self,
    clock: Arc<dyn Clock>,
    previous_now: Duration,
    installed_now: Duration,
  ) -> Option<Arc<dyn Clock>> {
    let shift = ClockCorrection::between(previous_now, installed_now);
    let old = self.installed.with(|installed| {
      let prior = installed.as_ref().map_or(ClockCorrection::ZERO, |clock| clock.correction);
      installed.replace(InstalledClock { clock, correction: prior.compose(shift) })
    });
    old.map(|sample| sample.clock)
  }

  /// Wakes the system boundary when a task is scheduled.
  pub(crate) fn notify_scheduled(&self) {
    if let ClockBase::System(boundary) = &self.base {
      if let Some(signal) = boundary.wake_signal() {
        signal.notify();
      }
    }
  }

  /// Shares the clock used for timers, including subsequent clock replacements.
  pub(crate) fn monotonic_clock(&self) -> Option<Arc<dyn Clock>> {
    let installed = self.installed.with(|clock| clock.is_some());
    let available = installed
      || match &self.base {
        | ClockBase::Standalone(_) => true,
        | ClockBase::System(boundary) => boundary.monotonic_time().is_some(),
      };
    available.then(|| Arc::from(Box::new(self.clone()) as Box<dyn Clock>))
  }
}
