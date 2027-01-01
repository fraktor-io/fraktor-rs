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

//! A clock that a scheduler updates.

#[cfg(test)]
#[path = "scheduled_clock_test.rs"]
mod tests;

use core::time::Duration;

use fraktor_actor_domain::timing::{time_after_update, MaxIncrement};
use fraktor_actor_port::Clock as RealTime;
use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::actor::scheduler::{FnSchedulerTask, ScheduleError, Scheduler, SchedulerTask, TaskExecutor};
use crate::kernel::sync::{arc_dyn, Arc, SharedU64};
use crate::kernel::timing::clock::{to_nanos, Clock, NanoClock};

/// A clock that reads the real time only once in an interval.
///
/// Its users need no exact time, and the real clock may be slow. A call of
/// [`current_time`](Clock::current_time) adds one nanosecond to the time of the last update.
/// Many calls bring the time close to the next update, and then it stays until that update.
/// The time never goes back.
///
/// The times are nanoseconds that turn from the greatest `i64` to the least, as
/// `System.nanoTime` may, so only the wrapping difference of two times has a meaning.
///
/// Mirrors `org.apache.pekko.util.ScheduledClock` (`Clock.scala:77-121`). The real time is that
/// of the clock port in place of `System.nanoTime`.
pub(crate) struct ScheduledClock {
  state: Arc<ClockState>,
}

impl ScheduledClock {
  /// Makes a clock at the time of `real_time`, which `scheduler` updates on `executor` with
  /// `update_interval` from one update to the next.
  ///
  /// The updates go on until the scheduler closes, as in Pekko.
  ///
  /// # Errors
  ///
  /// Returns why the scheduler does not take the update, for example
  /// [`ScheduleError::InvalidPeriod`] for an interval of zero.
  pub(crate) fn new(
    update_interval: Duration,
    scheduler: &dyn Scheduler,
    executor: Arc<dyn TaskExecutor>,
    real_time: Arc<dyn RealTime>,
  ) -> Result<Self, ScheduleError> {
    let state = Arc::new(ClockState::new(update_interval, real_time));
    let updated = Arc::clone(&state);
    let update: Arc<dyn SchedulerTask> = arc_dyn(FnSchedulerTask::new(move || updated.update()), |task| task);
    scheduler.schedule_with_fixed_delay(update_interval, update_interval, update, executor)?;
    Ok(Self { state })
  }
}

impl Clock for ScheduledClock {
  /// Returns the time in nanoseconds, which is one more than at the last call or update.
  ///
  /// The time stays when the calls have brought it close to the next update.
  fn current_time(&self) -> i64 {
    self.state.count()
  }

  /// Returns the time `duration` before now, and does not add to the time.
  fn earlier_time(&self, duration: Duration) -> i64 {
    self.state.time().wrapping_sub(to_nanos(duration))
  }
}

/// What the calls and the updates share. The times are the bits of an `i64`.
struct ClockState {
  time: SharedU64,
  updated_time: SharedU64,
  max_increment: MaxIncrement,
  increment_reached: AtomicBool,
  real_time: NanoClock,
}

impl ClockState {
  fn new(update_interval: Duration, real_time: Arc<dyn RealTime>) -> Self {
    let real_time = NanoClock::new(real_time);
    let now = real_time.current_time() as u64;
    Self {
      time: SharedU64::new(now),
      updated_time: SharedU64::new(now),
      max_increment: MaxIncrement::between_updates(to_nanos(update_interval)),
      increment_reached: AtomicBool::new(false),
      real_time,
    }
  }

  fn time(&self) -> i64 {
    self.time.load(Ordering::SeqCst) as i64
  }

  fn updated_time(&self) -> i64 {
    self.updated_time.load(Ordering::SeqCst) as i64
  }

  fn is_increment_reached(&self) -> bool {
    self.increment_reached.load(Ordering::SeqCst)
  }

  fn count(&self) -> i64 {
    if self.is_increment_reached() {
      return self.time();
    }
    let time = (self.time.fetch_add(1, Ordering::SeqCst) as i64).wrapping_add(1);
    if self.max_increment.is_reached(time, self.updated_time()) {
      self.increment_reached.store(true, Ordering::SeqCst);
    }
    time
  }

  /// Takes the real time. A call that counts meanwhile makes it start again, so that the time
  /// does not go back behind that call.
  fn update(&self) {
    loop {
      let current = self.time();
      let updated = time_after_update(current, self.real_time.current_time());
      let exchange = |time| (time == current as u64).then_some(updated as u64);
      if self.time.fetch_update(Ordering::SeqCst, Ordering::SeqCst, exchange).is_ok() {
        self.updated_time.store(updated as u64, Ordering::SeqCst);
        self.increment_reached.store(false, Ordering::SeqCst);
        return;
      }
    }
  }
}
