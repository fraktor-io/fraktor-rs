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

//! Backing trait for [`TimerScheduler`](crate::timer::TimerScheduler).

use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;

use crate::timer::TimerKey;

/// Object-safe implementation trait for a typed actor's timer scheduler.
///
/// Mirrors `TimerSchedulerCrossDslSupport[T]`.
pub trait TimerSchedulerImpl<T: 'static>: Send + Sync {
  /// Starts a one-shot timer that sends `msg` after `delay`.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  fn start_single_timer(&self, key: TimerKey, msg: T, delay: Duration) -> Result<(), ScheduleError>;

  /// Starts a periodic timer with fixed `delay` between executions.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  fn start_timer_with_fixed_delay(&self, key: TimerKey, msg: T, delay: Duration) -> Result<(), ScheduleError>;

  /// Starts a periodic timer with `initial_delay` and fixed `delay`.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  fn start_timer_with_fixed_delay_with_initial(
    &self,
    key: TimerKey,
    msg: T,
    initial_delay: Duration,
    delay: Duration,
  ) -> Result<(), ScheduleError>;

  /// Starts a periodic timer at fixed `interval`.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  fn start_timer_at_fixed_rate(&self, key: TimerKey, msg: T, interval: Duration) -> Result<(), ScheduleError>;

  /// Starts a periodic timer at fixed `interval` after `initial_delay`.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  fn start_timer_at_fixed_rate_with_initial(
    &self,
    key: TimerKey,
    msg: T,
    initial_delay: Duration,
    interval: Duration,
  ) -> Result<(), ScheduleError>;

  /// Returns whether a timer with `key` is currently active.
  fn is_timer_active(&self, key: &TimerKey) -> bool;

  /// Cancels the timer with `key`, if active.
  fn cancel(&self, key: &TimerKey);

  /// Cancels every active timer.
  fn cancel_all(&self);
}
