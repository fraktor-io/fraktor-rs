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

//! The idle timer and the quarantine timer of an association (`Association.scala:205-207`, `649-692`, `749-752`).

use alloc::string::ToString;
use core::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::scheduler::{Cancellable, FnSchedulerTask, ScheduleError, Scheduler, TaskExecutor},
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_stream_kernel::kernel::sync::Weak;

use super::TimedAssociation;
use crate::kernel::sync::LockCell;

#[cfg(test)]
#[path = "association_timers_test.rs"]
mod tests;

/// Whose timers run, and on which scheduler.
#[derive(Clone)]
struct TimerHost {
  scheduler: Arc<dyn Scheduler>,
  association: Weak<dyn TimedAssociation>,
}

/// The timer of one kind. It counts its cancellations, so that a booking notices one that came before it had its handle.
#[derive(Default)]
struct Timer {
  cancellations: u64,
  task: Option<Arc<dyn Cancellable>>,
}

impl Timer {
  fn take(&mut self) -> Option<Arc<dyn Cancellable>> {
    self.cancellations += 1;
    self.task.take()
  }

  /// Keeps `task`, unless there is one or `cancellations` is out of date. Returns the task that must not run.
  fn keep(&mut self, task: Arc<dyn Cancellable>, cancellations: u64) -> Option<Arc<dyn Cancellable>> {
    if self.task.is_some() || self.cancellations != cancellations {
      return Some(task);
    }
    self.task = Some(task);
    None
  }
}

#[derive(Default)]
struct Booked {
  host: Option<TimerHost>,
  idle: Timer,
  quarantined: Timer,
}

/// The timers of the outbound streams. Without a scheduler they never run.
pub(crate) struct AssociationTimers {
  booked: LockCell<Booked>,
}

impl AssociationTimers {
  pub(crate) fn new() -> Self {
    Self { booked: LockCell::new(SpinLockFactory.new_lock(), Booked::default()) }
  }

  pub(crate) fn attach(&self, scheduler: Arc<dyn Scheduler>, association: Weak<dyn TimedAssociation>) {
    let host = TimerHost { scheduler, association };
    let previous = self.booked.with(|booked| booked.host.replace(host));
    drop(previous);
  }

  /// Books `tick` for every `delay` after `initial_delay`, unless it is booked already (`setupIdleTimer`).
  pub(crate) fn book_idle(
    &self,
    (initial_delay, delay): (Duration, Duration),
    tick: impl Fn(&dyn TimedAssociation) + Send + Sync + 'static,
    executor: &Arc<dyn TaskExecutor>,
  ) {
    let (host, cancellations) = self
      .booked
      .with(|booked| (booked.host.clone().filter(|_| booked.idle.task.is_none()), booked.idle.cancellations));
    let Some(TimerHost { scheduler, association }) = host else { return };
    let task = FnSchedulerTask::new(move || {
      if let Some(association) = association.upgrade() {
        tick(&*association);
      }
    });
    let task = scheduler.schedule_with_fixed_delay(initial_delay, delay, Arc::new(task), Arc::clone(executor));
    let Some(task) = booked_or_reported(task, executor) else { return };
    // Another thread did the same thing and won, or cancelled the timer.
    cancel(self.booked.with(|booked| booked.idle.keep(task, cancellations)));
  }

  /// Books `stop` once after `delay`, in place of the one that is booked (`setupStopQuarantinedTimer`).
  pub(crate) fn book_quarantined(
    &self,
    delay: Duration,
    stop: impl Fn(&dyn TimedAssociation) + Send + Sync + 'static,
    executor: &Arc<dyn TaskExecutor>,
  ) {
    let (host, previous, cancellations) = self.booked.with(|booked| {
      let previous = booked.quarantined.take();
      (booked.host.clone(), previous, booked.quarantined.cancellations)
    });
    cancel(previous);
    let Some(TimerHost { scheduler, association }) = host else { return };
    let task = FnSchedulerTask::new(move || {
      if let Some(association) = association.upgrade() {
        stop(&*association);
      }
    });
    let task = scheduler.schedule_once(delay, Arc::new(task), Arc::clone(executor));
    let Some(task) = booked_or_reported(task, executor) else { return };
    // The timer that another thread booked later stays.
    cancel(self.booked.with(|booked| booked.quarantined.keep(task, cancellations)));
  }

  pub(crate) fn cancel_quarantined(&self) {
    cancel(self.booked.with(|booked| booked.quarantined.take()));
  }

  pub(crate) fn cancel_idle(&self) {
    cancel(self.booked.with(|booked| booked.idle.take()));
  }

  /// `cancelAllTimers` (`Association.scala:749-752`).
  pub(crate) fn cancel_all(&self) {
    self.cancel_idle();
    self.cancel_quarantined();
  }
}

/// Returns the task that a scheduler booked. `executor` reports that it did not take the
/// task of a timer without a delay, or has no thread for it. A scheduler that has closed goes with its system, and
/// nothing is left to stop.
fn booked_or_reported(
  booked: Result<Arc<dyn Cancellable>, ScheduleError>,
  executor: &Arc<dyn TaskExecutor>,
) -> Option<Arc<dyn Cancellable>> {
  if let Err(error @ (ScheduleError::TaskRefused(_) | ScheduleError::TaskKeptWithoutThread(_))) = &booked {
    executor.report_failure(Some(&error.to_string()));
  }
  booked.ok()
}

fn cancel(task: Option<Arc<dyn Cancellable>>) {
  if let Some(task) = task {
    task.cancel();
  }
}
