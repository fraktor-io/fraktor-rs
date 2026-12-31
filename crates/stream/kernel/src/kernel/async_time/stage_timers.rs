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

//! Timer operations of one stage (`TimerGraphStageLogic.scheduleOnce` and friends).

use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_stream_domain::async_time::TimerCadence;

use super::{timer_registry::TimerRegistryState, SharedClock, TimerKey};
use crate::kernel::sync::{LockCell, Weak};

/// The timer operations a timed stage calls from its handlers.
///
/// Holds the registry weakly: the registry owns the stage's handler, which owns this
/// handle, so a strong reference would keep both alive forever.
#[derive(Clone)]
pub struct StageTimers {
  registry: Weak<LockCell<TimerRegistryState>>,
  clock: SharedClock,
  stage_id: usize,
}

impl StageTimers {
  pub(crate) const fn new(registry: Weak<LockCell<TimerRegistryState>>, clock: SharedClock, stage_id: usize) -> Self {
    Self { registry, clock, stage_id }
  }

  /// Schedules `key` to fire once after `delay`, replacing its active timer (`scheduleOnce`,
  /// `GraphStage.scala:1999-2006`).
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the scheduler of the system, for example
  /// [`ScheduleError::DelayTooLong`], where Pekko's scheduler throws. The replaced timer is cancelled then as
  /// well, and `key` has no active timer.
  pub fn schedule_once(&self, key: TimerKey, delay: Duration) -> Result<(), ScheduleError> {
    self.schedule(key, delay, TimerCadence::Once)
  }

  /// Fires after `initial_delay`, then waits `delay` after each firing, replacing the active
  /// timer for `key` (`scheduleWithFixedDelay`, `GraphStage.scala:2024-2036`).
  ///
  /// # Errors
  ///
  /// Returns [`ScheduleError::InvalidPeriod`] if `delay` is zero
  /// (`LightArrayRevolverScheduler.scala:127-128,242-246`). Any timer already registered for
  /// `key` keeps its deadline and generation. A zero `initial_delay` is valid. Every other error is
  /// one of the scheduler, as for [`schedule_once`](Self::schedule_once).
  pub fn schedule_with_fixed_delay(
    &self,
    key: TimerKey,
    initial_delay: Duration,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    let cadence = TimerCadence::fixed_delay(SharedClock::nanos_of(delay))
      .ok_or_else(|| ScheduleError::InvalidPeriod("Fixed delay must be positive".into()))?;
    self.schedule(key, initial_delay, cadence)
  }

  /// Fires after `initial_delay` and then at a fixed rate, replacing the active timer for `key`
  /// (`scheduleAtFixedRate`, `GraphStage.scala:2058-2084`).
  ///
  /// Each deadline advances by `interval` from the previous scheduled deadline. Late delivery
  /// can therefore cause a burst of callbacks as the timer catches up. Use
  /// [`schedule_with_fixed_delay`](Self::schedule_with_fixed_delay) to space out late firings.
  ///
  /// # Errors
  ///
  /// Returns [`ScheduleError::InvalidPeriod`] if `interval` is zero. Any timer already
  /// registered for `key` keeps its deadline and generation. A zero `initial_delay` is valid. Every other error is
  /// one of the scheduler, as for [`schedule_once`](Self::schedule_once).
  pub fn schedule_at_fixed_rate(
    &self,
    key: TimerKey,
    initial_delay: Duration,
    interval: Duration,
  ) -> Result<(), ScheduleError> {
    let cadence = TimerCadence::fixed_rate(SharedClock::nanos_of(interval))
      .ok_or_else(|| ScheduleError::InvalidPeriod("Fixed-rate interval must be positive".into()))?;
    self.schedule(key, initial_delay, cadence)
  }

  fn schedule(&self, key: TimerKey, initial_delay: Duration, cadence: TimerCadence) -> Result<(), ScheduleError> {
    let Some(registry) = self.registry.upgrade() else {
      return Ok(());
    };
    let deadline = self.clock.now_nanos().wrapping_add(SharedClock::nanos_of(initial_delay));
    let (replaced, hosted) =
      registry.with(|state| (state.cancel(self.stage_id, key), state.schedule(self.stage_id, key, deadline, cadence)));
    drop(replaced);
    match hosted {
      | Some((host, timer)) => TimerRegistryState::arm(&registry, &host, timer, initial_delay),
      | None => Ok(()),
    }
  }

  /// Cancels `key` and its task (`cancelTimer`).
  pub fn cancel(&self, key: TimerKey) {
    if let Some(registry) = self.registry.upgrade() {
      let task = registry.with(|state| state.cancel(self.stage_id, key));
      drop(task);
    }
  }

  /// Cancels every timer of the stage with its task and drops its `onTimer` handler (`afterPostStop`).
  ///
  /// # Panics
  ///
  /// Goes on with the first panic of a destructor once every task and the handler are gone. Behind the `postStop`
  /// of the stage the interpreter logs it as a failure of that end (`GraphInterpreter.scala:859-868`).
  pub fn release(&self) {
    if let Some(registry) = self.registry.upgrade() {
      registry.with(|state| state.detach(self.stage_id)).release();
    }
  }

  /// Returns whether `key` has an active timer (`isTimerActive`).
  #[must_use]
  pub fn is_active(&self, key: TimerKey) -> bool {
    self.registry.upgrade().is_some_and(|registry| registry.with(|state| state.is_active(self.stage_id, key)))
  }

  /// Returns the current time of the stream's clock, in wrapping nanoseconds.
  #[must_use]
  pub fn now_nanos(&self) -> i64 {
    self.clock.now_nanos()
  }

  /// Returns the stream's clock.
  #[must_use]
  pub const fn clock(&self) -> &SharedClock {
    &self.clock
  }
}
