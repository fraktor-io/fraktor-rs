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
use std::time::Duration;

use fraktor_actor_port::scheduler::{SchedulerTick, TickOutcome};

#[cfg(test)]
#[path = "revolver_scheduler_driver_test.rs"]
mod tests;

#[cfg(windows)]
const MIN_SLEEP_ADJUSTMENT: Duration = Duration::from_millis(10);
#[cfg(not(windows))]
const MIN_SLEEP_ADJUSTMENT: Duration = Duration::from_millis(1);

/// Drives a scheduler's wheel on a dedicated OS thread, through the
/// [`SchedulerTick`] port alone.
///
/// Mirrors the timer thread loop of Pekko's `LightArrayRevolverScheduler`,
/// waking immediately when [`close`](Self::close) or [`Drop`] stops the driver.
/// The driver decides only when to call the next step; what a step does stays
/// the scheduler's.
pub struct RevolverSchedulerDriver {
  scheduler: StdArc<dyn SchedulerTick>,
  wake: StdArc<(Mutex<bool>, Condvar)>,
  handle: Mutex<Option<JoinHandle<()>>>,
}

impl RevolverSchedulerDriver {
  /// Starts a background thread that advances `scheduler` until it is closed.
  ///
  /// # Panics
  ///
  /// Panics if the OS refuses to spawn the scheduler thread.
  pub fn start<S: SchedulerTick + 'static>(scheduler: StdArc<S>) -> Self {
    let scheduler: StdArc<dyn SchedulerTick> = scheduler;
    let wake = StdArc::new((Mutex::new(false), Condvar::new()));
    let worker_scheduler = StdArc::clone(&scheduler);
    let worker_wake = StdArc::clone(&wake);
    let handle = thread::Builder::new()
      .name(String::from("fraktor-scheduler"))
      .spawn(move || {
        Self::run_loop(&*worker_scheduler, &worker_wake);
      })
      .expect("failed to spawn fraktor-scheduler thread");
    Self { scheduler, wake, handle: Mutex::new(Some(handle)) }
  }

  fn run_loop(scheduler: &dyn SchedulerTick, wake: &(Mutex<bool>, Condvar)) {
    struct CloseOnExit<'a> {
      scheduler: &'a dyn SchedulerTick,
    }
    impl Drop for CloseOnExit<'_> {
      fn drop(&mut self) {
        if !self.scheduler.is_closed() {
          self.scheduler.close();
        }
      }
    }
    let _close_on_exit = CloseOnExit { scheduler };
    let (lock, condvar) = wake;
    loop {
      let step = panic::catch_unwind(AssertUnwindSafe(|| scheduler.next_tick()));
      match step {
        | Ok(TickOutcome::Advanced) => {},
        | Ok(TickOutcome::Sleep(duration)) => {
          let sleep_for = duration.max(MIN_SLEEP_ADJUSTMENT);
          let guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
          if *guard || scheduler.is_closed() {
            break;
          }
          let wait_result = condvar.wait_timeout(guard, sleep_for);
          drop(wait_result);
        },
        | Ok(TickOutcome::Stopped) => break,
        | Err(payload) => {
          report_step_panic(&payload);
          let guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
          if *guard || scheduler.is_closed() {
            break;
          }
        },
      }
    }
  }

  /// Closes the underlying scheduler, wakes the driver thread, and waits for it
  /// to exit. Calling `close` more than once is idempotent.
  pub fn close(&self) {
    self.scheduler.close();
    let (lock, condvar) = &*self.wake;
    {
      let mut stopped = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      *stopped = true;
    }
    condvar.notify_all();
    let join_handle = {
      let mut slot = self.handle.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      slot.take()
    };
    if let Some(handle) = join_handle {
      if handle.thread().id() != thread::current().id() {
        drop(handle.join());
      }
    }
  }
}

impl Drop for RevolverSchedulerDriver {
  fn drop(&mut self) {
    self.close();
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
