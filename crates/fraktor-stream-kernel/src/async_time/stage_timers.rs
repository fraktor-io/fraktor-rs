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

use super::{SharedClock, TimerKey, TimerRegistryState};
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

  /// Schedules `key` to fire once after `delay`, replacing its active timer (`scheduleOnce`).
  pub fn schedule_once(&self, key: TimerKey, delay: Duration) {
    let deadline = self.clock.now_nanos().wrapping_add(SharedClock::nanos_of(delay));
    let waker = self.registry.upgrade().and_then(|registry| {
      registry.with(|state| {
        state.schedule(self.stage_id, key, deadline, None);
        state.waker_clone()
      })
    });
    if let Some(waker) = waker {
      waker();
    }
  }

  /// Schedules `key` to fire after `initial_delay` and then every `delay`, replacing its
  /// active timer (`scheduleWithFixedDelay`).
  pub fn schedule_with_fixed_delay(&self, key: TimerKey, initial_delay: Duration, delay: Duration) {
    let deadline = self.clock.now_nanos().wrapping_add(SharedClock::nanos_of(initial_delay));
    let interval = SharedClock::nanos_of(delay).max(1);
    let waker = self.registry.upgrade().and_then(|registry| {
      registry.with(|state| {
        state.schedule(self.stage_id, key, deadline, Some(interval));
        state.waker_clone()
      })
    });
    if let Some(waker) = waker {
      waker();
    }
  }

  /// Cancels `key` (`cancelTimer`).
  pub fn cancel(&self, key: TimerKey) {
    if let Some(registry) = self.registry.upgrade() {
      registry.with(|state| state.cancel(self.stage_id, key));
    }
  }

  /// Cancels every timer of the stage and drops its `onTimer` handler (`afterPostStop`).
  pub fn release(&self) {
    if let Some(registry) = self.registry.upgrade() {
      let handler = registry.with(|state| state.detach(self.stage_id));
      drop(handler);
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
