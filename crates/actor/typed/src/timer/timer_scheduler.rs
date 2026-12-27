// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Timer scheduler handle provided by `Behaviors::with_timers`.

use alloc::sync::Arc;
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;

use crate::{internal::timer::TimerSchedulerImpl, timer::TimerKey};

/// Schedules messages to the owning actor with automatic lifecycle management.
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.TimerScheduler`. Cheap to
/// clone so it can be moved into message and signal handlers.
pub struct TimerScheduler<T: 'static> {
  inner: Arc<dyn TimerSchedulerImpl<T>>,
}

impl<T: 'static> Clone for TimerScheduler<T> {
  fn clone(&self) -> Self {
    Self { inner: Arc::clone(&self.inner) }
  }
}

impl<T: 'static> TimerScheduler<T> {
  /// Wraps `inner` as a [`TimerScheduler`].
  pub fn new(inner: Arc<dyn TimerSchedulerImpl<T>>) -> Self {
    Self { inner }
  }

  /// Starts a one-shot timer identified by `key` that sends `msg` after
  /// `delay`.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  pub fn start_single_timer(&self, key: impl Into<TimerKey>, msg: T, delay: Duration) -> Result<(), ScheduleError> {
    self.inner.start_single_timer(key.into(), msg, delay)
  }

  /// Starts a periodic timer identified by `key` with a fixed `delay` between
  /// executions.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  pub fn start_timer_with_fixed_delay(
    &self,
    key: impl Into<TimerKey>,
    msg: T,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    self.inner.start_timer_with_fixed_delay(key.into(), msg, delay)
  }

  /// Starts a periodic timer identified by `key` with an `initial_delay`
  /// followed by fixed `delay` between executions.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  pub fn start_timer_with_fixed_delay_with_initial(
    &self,
    key: impl Into<TimerKey>,
    msg: T,
    initial_delay: Duration,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    self.inner.start_timer_with_fixed_delay_with_initial(key.into(), msg, initial_delay, delay)
  }

  /// Starts a periodic timer identified by `key` firing at a fixed `interval`.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  pub fn start_timer_at_fixed_rate(
    &self,
    key: impl Into<TimerKey>,
    msg: T,
    interval: Duration,
  ) -> Result<(), ScheduleError> {
    self.inner.start_timer_at_fixed_rate(key.into(), msg, interval)
  }

  /// Starts a periodic timer identified by `key` firing at a fixed `interval`
  /// after `initial_delay`.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  pub fn start_timer_at_fixed_rate_with_initial(
    &self,
    key: impl Into<TimerKey>,
    msg: T,
    initial_delay: Duration,
    interval: Duration,
  ) -> Result<(), ScheduleError> {
    self.inner.start_timer_at_fixed_rate_with_initial(key.into(), msg, initial_delay, interval)
  }

  /// Returns whether a timer identified by `key` is currently active.
  pub fn is_timer_active(&self, key: impl Into<TimerKey>) -> bool {
    self.inner.is_timer_active(&key.into())
  }

  /// Cancels the timer identified by `key`, if active.
  pub fn cancel(&self, key: impl Into<TimerKey>) {
    self.inner.cancel(&key.into());
  }

  /// Cancels every active timer.
  pub fn cancel_all(&self) {
    self.inner.cancel_all();
  }
}
