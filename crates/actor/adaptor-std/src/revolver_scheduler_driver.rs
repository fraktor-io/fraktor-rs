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

//! Standard-library background thread driver for a scheduler's wheel.

use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc as StdArc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fraktor_actor_port::scheduler::{SchedulerTick, TickOutcome};

#[cfg(test)]
#[path = "revolver_scheduler_driver_test.rs"]
mod tests;

#[cfg(windows)]
const MIN_SLEEP_ADJUSTMENT: Duration = Duration::from_millis(10);
#[cfg(not(windows))]
const MIN_SLEEP_ADJUSTMENT: Duration = Duration::from_millis(1);

/// Default limit `close` waits for a running step before giving up, matching
/// Apache Pekko v2.0.0 `pekko.scheduler.shutdown-timeout = 5s`
/// (`actor/src/main/resources/reference.conf:971-975`,
/// `LightArrayRevolverScheduler.scala:188-210`).
const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

struct DriverState {
  stopped: bool,
  exited: bool,
}

/// Drives a scheduler's wheel on a dedicated OS thread, through the
/// [`SchedulerTick`] port alone.
///
/// Mirrors the timer thread loop of Pekko's `LightArrayRevolverScheduler`,
/// waking immediately when [`close`](Self::close) or [`Drop`] stops the driver
/// and waiting at most the shutdown timeout for an in-flight step.
/// The driver decides only when to call the next step; what a step does stays
/// the scheduler's.
pub struct RevolverSchedulerDriver {
  scheduler: StdArc<dyn SchedulerTick>,
  wake: StdArc<(Mutex<DriverState>, Condvar)>,
  handle: Mutex<Option<JoinHandle<()>>>,
  shutdown_timeout: Duration,
}

impl RevolverSchedulerDriver {
  /// Starts a background thread that advances `scheduler` until it is closed.
  ///
  /// # Panics
  ///
  /// Panics if the OS refuses to spawn the scheduler thread.
  pub fn start<S: SchedulerTick + 'static>(scheduler: StdArc<S>) -> Self {
    let scheduler: StdArc<dyn SchedulerTick> = scheduler;
    let wake = StdArc::new((Mutex::new(DriverState { stopped: false, exited: false }), Condvar::new()));
    let worker_scheduler = StdArc::clone(&scheduler);
    let worker_wake = StdArc::clone(&wake);
    let handle = thread::Builder::new()
      .name(String::from("fraktor-scheduler"))
      .spawn(move || {
        Self::run_loop(&*worker_scheduler, &worker_wake);
      })
      .expect("failed to spawn fraktor-scheduler thread");
    Self { scheduler, wake, handle: Mutex::new(Some(handle)), shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT }
  }

  fn run_loop(scheduler: &dyn SchedulerTick, wake: &(Mutex<DriverState>, Condvar)) {
    struct ExitGuard<'a> {
      scheduler: &'a dyn SchedulerTick,
      wake: &'a (Mutex<DriverState>, Condvar),
    }
    impl Drop for ExitGuard<'_> {
      fn drop(&mut self) {
        if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| {
          if !self.scheduler.is_closed() {
            close_and_report(self.scheduler);
          }
        })) {
          report_step_panic(&payload);
        }
        let (lock, condvar) = self.wake;
        {
          let mut state = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
          state.exited = true;
        }
        condvar.notify_all();
      }
    }
    let _exit_guard = ExitGuard { scheduler, wake };
    let (lock, condvar) = wake;
    loop {
      let step = panic::catch_unwind(AssertUnwindSafe(|| scheduler.next_tick()));
      match step {
        | Ok(TickOutcome::Advanced) => {},
        | Ok(TickOutcome::Sleep(duration)) => {
          let sleep_for = duration.max(MIN_SLEEP_ADJUSTMENT);
          let guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
          if guard.stopped || scheduler.is_closed() {
            break;
          }
          let wait_result = condvar.wait_timeout(guard, sleep_for);
          drop(wait_result);
        },
        | Ok(TickOutcome::Stopped) => break,
        | Err(payload) => {
          report_step_panic(&payload);
          let guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
          if guard.stopped || scheduler.is_closed() {
            break;
          }
        },
      }
    }
  }

  /// Closes the underlying scheduler, wakes the driver thread, and waits up to
  /// the shutdown timeout (5 s by default) for it to exit. Calling `close`
  /// more than once is idempotent. A timeout, of the scheduler or of the driver
  /// thread, is written to stderr.
  pub fn close(&self) {
    close_and_report(&*self.scheduler);
    let (lock, condvar) = &*self.wake;
    {
      let mut state = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      state.stopped = true;
    }
    condvar.notify_all();
    let join_handle = {
      let mut slot = self.handle.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      slot.take()
    };
    let Some(handle) = join_handle else {
      return;
    };
    if handle.thread().id() == thread::current().id() {
      return;
    }
    let deadline = Instant::now() + self.shutdown_timeout;
    let mut state = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    while !state.exited {
      let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
        eprintln!(
          "RevolverSchedulerDriver: close timed out after {:?} waiting for scheduler thread to stop",
          self.shutdown_timeout
        );
        return;
      };
      let (next_state, wait_result) = condvar.wait_timeout(state, remaining).unwrap_or_else(|p| p.into_inner());
      state = next_state;
      if wait_result.timed_out() && !state.exited {
        eprintln!(
          "RevolverSchedulerDriver: close timed out after {:?} waiting for scheduler thread to stop",
          self.shutdown_timeout
        );
        return;
      }
    }
    drop(state);
    drop(handle.join());
  }
}

impl Drop for RevolverSchedulerDriver {
  fn drop(&mut self) {
    self.close();
  }
}

fn close_and_report(scheduler: &dyn SchedulerTick) {
  if let Err(error) = scheduler.close() {
    eprintln!("RevolverSchedulerDriver: the scheduler did not close cleanly: {error}");
  }
}

fn report_step_panic(payload: &(dyn Any + Send)) {
  let message = payload
    .downcast_ref::<&'static str>()
    .copied()
    .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
    .unwrap_or("<non-string panic>");
  eprintln!("RevolverSchedulerDriver: exception on timer thread: {message}");
}
