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

//! Cooperative shutdown handle and latched condition-variable wake primitive.

use std::{
  mem,
  sync::{Arc, Condvar, Mutex, MutexGuard, Weak},
  task::Wake,
  time::Instant,
};

use super::DriverError;

#[derive(Default)]
struct LatchState {
  notified: bool,
  shutdown: bool,
}

#[derive(Default)]
pub(crate) struct WakeLatch {
  state: Mutex<LatchState>,
  condvar: Condvar,
}

impl WakeLatch {
  pub(crate) fn notify(&self) {
    {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      state.notified = true;
    }
    self.condvar.notify_one();
  }

  pub(crate) fn signal_shutdown(&self) {
    {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      state.shutdown = true;
    }
    self.condvar.notify_all();
  }

  fn check_interrupt(state: &LatchState, deadline: Option<Instant>) -> Result<(), DriverError> {
    if state.shutdown {
      return Err(DriverError::Shutdown);
    }
    if deadline.is_some_and(|limit| Instant::now() >= limit) {
      return Err(DriverError::TimedOut);
    }
    Ok(())
  }

  fn park_once<'a>(
    &self,
    state: MutexGuard<'a, LatchState>,
    deadline: Option<Instant>,
  ) -> Result<MutexGuard<'a, LatchState>, DriverError> {
    let Some(limit) = deadline else {
      return Ok(self.condvar.wait(state).unwrap_or_else(|poisoned| poisoned.into_inner()));
    };
    let remaining = limit.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
      return Err(DriverError::TimedOut);
    }
    let (guard, result) = self.condvar.wait_timeout(state, remaining).unwrap_or_else(|poisoned| poisoned.into_inner());
    if guard.shutdown {
      return Err(DriverError::Shutdown);
    }
    if result.timed_out() && !guard.notified {
      return Err(DriverError::TimedOut);
    }
    Ok(guard)
  }

  pub(crate) fn wait_until(&self, deadline: Option<Instant>) -> Result<(), DriverError> {
    let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    Self::check_interrupt(&state, deadline)?;
    while !state.notified && !state.shutdown {
      state = self.park_once(state, deadline)?;
    }
    Self::check_interrupt(&state, deadline)?;
    state.notified = false;
    Ok(())
  }
}

impl Wake for WakeLatch {
  fn wake(self: Arc<Self>) {
    self.notify();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.notify();
  }
}

#[derive(Default)]
struct ShutdownState {
  triggered: bool,
  waiters: Vec<Weak<WakeLatch>>,
}

/// Cooperative shutdown signal shared with [`super::SyncDriver`] instances.
///
/// Calling [`Self::trigger`] marks the handle shut down and wakes all currently parked
/// synchronous driver waits outside internal locks.
#[derive(Clone, Default)]
pub struct DriverShutdown {
  state: Arc<Mutex<ShutdownState>>,
}

impl DriverShutdown {
  /// Creates a new active shutdown handle.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Returns `true` once [`Self::trigger`] has been called.
  #[must_use]
  pub fn is_triggered(&self) -> bool {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).triggered
  }

  /// Signals shutdown and unblocks all waiting [`super::SyncDriver`] calls.
  pub fn trigger(&self) {
    let waiters = {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      state.triggered = true;
      mem::take(&mut state.waiters)
    };
    for waiter in waiters {
      if let Some(latch) = waiter.upgrade() {
        latch.signal_shutdown();
      }
    }
  }

  pub(crate) fn attach(&self, latch: &Arc<WakeLatch>) -> bool {
    let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if state.triggered {
      return false;
    }
    state.waiters.retain(|entry| entry.strong_count() > 0);
    state.waiters.push(Arc::downgrade(latch));
    true
  }
}
