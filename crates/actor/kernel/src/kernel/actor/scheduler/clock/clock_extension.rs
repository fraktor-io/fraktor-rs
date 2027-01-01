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

//! The clock that the users of an actor system share.

#[cfg(test)]
#[path = "clock_extension_test.rs"]
mod tests;

use alloc::string::ToString;
use core::time::Duration;

use fraktor_actor_domain::timing::ClockChoice;

use super::{ClockExtensionId, ScheduledClockInterval};
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::extension::{Extension, ExtensionError};
use crate::kernel::actor::scheduler::{ScheduleError, ScheduledClock};
use crate::kernel::sync::Arc;
use crate::kernel::timing::clock::{Clock, NanoClock};

/// The clock that the users of an actor system share.
///
/// Its users note when something was last used and need no exact time. So by default the
/// scheduler of the system updates the clock once a second, and a call of
/// [`current_time`](Clock::current_time) in between adds one nanosecond. The updates run on the
/// default dispatcher and end with the system. With a [`ScheduledClockInterval`] of zero the
/// clock reads the real time at every call.
///
/// Mirrors the clock that `org.apache.pekko.util.Clock(system)` returns (`Clock.scala:36-50`).
///
/// # Examples
///
/// ```
/// use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
/// use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
/// use fraktor_actor_kernel::kernel::actor::scheduler::clock::ClockExtension;
/// use fraktor_actor_kernel::kernel::timing::clock::Clock;
///
/// /// Stamps something in an actor of `system`.
/// fn stamp(system: &WeakActorSystem) -> Result<i64, ExtensionError> {
///   Ok(ClockExtension::get(system)?.current_time())
/// }
/// ```
pub struct ClockExtension {
  chosen: Chosen,
}

enum Chosen {
  Nano(NanoClock),
  Scheduled(ScheduledClock),
}

impl Extension for ClockExtension {}

impl ClockExtension {
  /// Returns the clock of `system`, which the first caller creates.
  ///
  /// # Errors
  ///
  /// Fails when the scheduler does not take the update of the clock, for example because the
  /// system has ended or the interval is longer than the scheduler can wait, and when the
  /// platform has no clock. The name of the cause is that of the [`ScheduleError`], or
  /// `MissingMonotonicClock`. The system keeps the failure for later callers.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn get(system: &WeakActorSystem) -> Result<Arc<Self>, ExtensionError> {
    system.register_extension_with(&ClockExtensionId, Self::create)
  }

  /// Mirrors `createExtension` (`Clock.scala:43-49`).
  pub(super) fn create(system: &WeakActorSystem) -> Result<Self, ExtensionError> {
    let interval = system.read_setup(|setup| setup.get::<ScheduledClockInterval>().copied()).flatten();
    let real_time = system
      .monotonic_clock()
      .ok_or_else(|| ExtensionError::new("MissingMonotonicClock", "the clock extension requires a monotonic clock"))?;
    let chosen = match ClockChoice::decide(interval.unwrap_or_default().duration().as_nanos()) {
      | ClockChoice::Nano => Chosen::Nano(NanoClock::new(real_time)),
      | ClockChoice::Scheduled { update_nanos } => {
        let interval = Duration::from_nanos_u128(update_nanos);
        let dispatcher = system.upgrade().execution_context();
        let clock = ScheduledClock::new(interval, &*system.scheduler(), dispatcher, real_time);
        Chosen::Scheduled(clock.map_err(Self::refused)?)
      },
    };
    Ok(Self { chosen })
  }

  /// Names the [`ScheduleError`] with which the scheduler refuses the update.
  fn refused(error: ScheduleError) -> ExtensionError {
    let cause = match &error {
      | ScheduleError::InvalidPeriod(_) => "InvalidPeriod",
      | ScheduleError::DelayTooLong(_) => "DelayTooLong",
      | ScheduleError::SchedulerShutDown(_) => "SchedulerShutDown",
      | ScheduleError::TaskRefused(_) => "TaskRefused",
      | ScheduleError::TaskKeptWithoutThread(_) => "TaskKeptWithoutThread",
    };
    ExtensionError::new(cause, error.to_string())
  }
}

impl Clock for ClockExtension {
  fn current_time(&self) -> i64 {
    match &self.chosen {
      | Chosen::Nano(clock) => clock.current_time(),
      | Chosen::Scheduled(clock) => clock.current_time(),
    }
  }

  fn earlier_time(&self, duration: Duration) -> i64 {
    match &self.chosen {
      | Chosen::Nano(clock) => clock.earlier_time(duration),
      | Chosen::Scheduled(clock) => clock.earlier_time(duration),
    }
  }
}
