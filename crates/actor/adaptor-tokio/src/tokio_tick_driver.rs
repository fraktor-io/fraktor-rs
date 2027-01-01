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

//! A tokio task that drives a scheduler's wheel.

use core::time::Duration;
use std::any::Any;
use std::sync::Arc;

use fraktor_actor_port::scheduler::{SchedulerTick, TickOutcome};
use tokio::runtime::Handle;
use tokio::sync::{Mutex, Notify};
use tokio::task::{spawn_blocking, JoinError, JoinHandle};
use tokio::time::timeout;

#[cfg(test)]
#[path = "tokio_tick_driver_test.rs"]
mod tests;

/// The shortest sleep between two steps, so a wheel that reports no wait does
/// not spin the task.
const MIN_SLEEP: Duration = Duration::from_millis(1);

/// Drives a scheduler's wheel on a task of a tokio runtime, through the
/// [`SchedulerTick`] port alone.
///
/// The task runs each step on the blocking pool, one at a time, and sleeps on
/// the runtime's timer for as long as the wheel reports.
///
/// Use [`shutdown`](Self::shutdown) to wait for the last step. Dropping the
/// driver requests a close and lets the task finish on its runtime.
pub struct TokioTickDriver {
  scheduler: Arc<dyn SchedulerTick>,
  stop: Arc<Notify>,
  task: Mutex<TickTask>,
}

enum TickTask {
  Running(JoinHandle<()>),
  Finished(Result<(), Arc<JoinError>>),
}

impl TokioTickDriver {
  /// Spawns a task, on the runtime `handle` names, that advances `scheduler`
  /// until it is closed.
  pub fn start<S: SchedulerTick + 'static>(handle: &Handle, scheduler: Arc<S>) -> Self {
    let scheduler: Arc<dyn SchedulerTick> = scheduler;
    let stop = Arc::new(Notify::new());
    let task = handle.spawn(drive(Arc::clone(&scheduler), Arc::clone(&stop)));
    Self { scheduler, stop, task: Mutex::new(TickTask::Running(task)) }
  }

  /// Closes the scheduler and wakes the driver if it is sleeping.
  ///
  /// A step that already started can finish after this call returns. An error of the
  /// scheduler is written to stderr.
  pub fn close(&self) {
    close_and_report(&*self.scheduler);
    self.stop.notify_one();
  }

  /// Closes the scheduler and joins the driver including any step in flight.
  ///
  /// After success, the driver has finished using the scheduler's resources.
  /// Callers may retry the wait after cancellation or wait concurrently.
  ///
  /// # Errors
  ///
  /// Returns the join error if the runtime cancelled the driver task or it
  /// panicked. A cancelled task can still have a step in the blocking pool.
  pub async fn shutdown(&self) -> Result<(), Arc<JoinError>> {
    self.close();
    let mut task = self.task.lock().await;
    let outcome = match &mut *task {
      | TickTask::Running(join) => join.await.map_err(Arc::new),
      | TickTask::Finished(outcome) => return outcome.clone(),
    };
    *task = TickTask::Finished(outcome.clone());
    outcome
  }
}

impl Drop for TokioTickDriver {
  fn drop(&mut self) {
    self.close();
  }
}

async fn drive(scheduler: Arc<dyn SchedulerTick>, stop: Arc<Notify>) {
  struct CloseOnAbort {
    scheduler: Option<Arc<dyn SchedulerTick>>,
  }
  impl Drop for CloseOnAbort {
    fn drop(&mut self) {
      if let Some(scheduler) = self.scheduler.take() {
        if !scheduler.is_closed() {
          close_and_report(&*scheduler);
        }
      }
    }
  }
  let mut close_on_abort = CloseOnAbort { scheduler: Some(Arc::clone(&scheduler)) };
  while !scheduler.is_closed() {
    let wheel = Arc::clone(&scheduler);
    let step = spawn_blocking(move || if wheel.is_closed() { TickOutcome::Stopped } else { wheel.next_tick() }).await;
    let outcome = match step {
      | Ok(outcome) => outcome,
      | Err(error) if error.is_panic() => {
        let payload = error.into_panic();
        report_step_panic(&*payload);
        continue;
      },
      | Err(_) => {
        // Blocking task cancelled (driver cannot go on): leave `close_on_abort`
        // armed so the scheduler closes and rejects future schedules (#2594).
        return;
      },
    };
    match outcome {
      | TickOutcome::Advanced => {},
      | TickOutcome::Sleep(duration) => {
        if scheduler.is_closed() || timeout(duration.max(MIN_SLEEP), stop.notified()).await.is_ok() {
          break;
        }
      },
      | TickOutcome::Stopped => break,
    }
  }
  close_on_abort.scheduler = None;
}

fn close_and_report(scheduler: &dyn SchedulerTick) {
  if let Err(error) = scheduler.close() {
    eprintln!("TokioTickDriver: the scheduler did not close cleanly: {error}");
  }
}

fn report_step_panic(payload: &(dyn Any + Send)) {
  let message = payload
    .downcast_ref::<&'static str>()
    .copied()
    .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
    .unwrap_or("<non-string panic>");
  eprintln!("TokioTickDriver: exception on timer task: {message}");
}
