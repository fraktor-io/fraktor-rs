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

//! Actor-scoped timer scheduling contract.

use core::time::Duration;

use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::message::Message;

/// Schedules messages to be sent to an actor with lifecycle-aware cancellation.
///
/// Mirrors `org.apache.pekko.actor.TimerScheduler`. Timers are identified by a
/// string key: starting a timer with an already active key cancels the prior
/// registration and discards any in-flight message from the superseded
/// generation.
pub trait TimerScheduler {
  /// Starts a single-shot timer that sends `message` to the owning actor after
  /// `timeout`.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  fn start_single_timer(&mut self, key: &str, message: Message, timeout: Duration) -> Result<(), ScheduleError>;

  /// Starts a repeating timer that sends `message` after `delay` and then
  /// repeatedly with `delay` between consecutive deliveries.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  fn start_timer_with_fixed_delay(&mut self, key: &str, message: Message, delay: Duration)
    -> Result<(), ScheduleError>;

  /// Starts a repeating timer that sends `message` after `initial_delay` and
  /// then repeatedly with `delay` between consecutive deliveries.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  fn start_timer_with_fixed_delay_with_initial(
    &mut self,
    key: &str,
    message: Message,
    initial_delay: Duration,
    delay: Duration,
  ) -> Result<(), ScheduleError>;

  /// Starts a repeating timer that sends `message` after `interval` and then
  /// repeatedly at a fixed `interval`, compensating for drift.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  fn start_timer_at_fixed_rate(&mut self, key: &str, message: Message, interval: Duration)
    -> Result<(), ScheduleError>;

  /// Starts a repeating timer that sends `message` after `initial_delay` and
  /// then repeatedly at a fixed `interval`, compensating for drift.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the actor system's scheduler when it
  /// refuses the timer. No timer is active under `key` then: the one it named
  /// before is already cancelled.
  fn start_timer_at_fixed_rate_with_initial(
    &mut self,
    key: &str,
    message: Message,
    initial_delay: Duration,
    interval: Duration,
  ) -> Result<(), ScheduleError>;

  /// Returns `true` if a timer with `key` is currently active.
  fn is_timer_active(&self, key: &str) -> bool;

  /// Cancels the timer with `key`, if active.
  fn cancel(&mut self, key: &str);

  /// Cancels all active timers owned by this scheduler.
  fn cancel_all(&mut self);
}
