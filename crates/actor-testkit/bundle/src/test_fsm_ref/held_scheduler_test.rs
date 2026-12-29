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

//! A scheduler that takes a task only when a test tells it to.
//!
//! In Pekko the timer thread marks a task as executed and then hands it to the
//! dispatcher of its actor (`LightArrayRevolverScheduler.scala:403-413`). A
//! cancel between the two comes too late, and the task still sends its message.
//! [`Reservation::take`] and [`Reservation::run`] are these two halves, so a
//! test can put any step of the actor between them.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, RepeatControl, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};

/// What a cancel and a run leave behind.
#[derive(Default)]
struct Progress {
  taken: AtomicBool,
  /// Somebody asked for the cancel, in time or too late.
  cancelled: AtomicBool,
  /// The scheduler will not run the task again.
  over: AtomicBool,
}

impl Cancellable for Progress {
  fn cancel(&self) -> bool {
    !self.cancelled.swap(true, Ordering::SeqCst) && !self.taken.load(Ordering::SeqCst)
  }

  fn is_cancelled(&self) -> bool {
    self.cancelled.load(Ordering::SeqCst) && !self.taken.load(Ordering::SeqCst)
  }
}

/// A task of the scheduler.
#[derive(Clone)]
pub(super) struct Reservation {
  pub(super) delay: Duration,
  repeats: bool,
  task: Arc<dyn SchedulerTask>,
  executor: Arc<dyn TaskExecutor>,
  progress: Arc<Progress>,
}

impl Reservation {
  /// The task is due. From here on a cancel does not stop a task that runs
  /// once. It still ends the later rounds of one that repeats.
  pub(super) fn take(&self) {
    self.progress.taken.fetch_or(!self.repeats, Ordering::SeqCst);
  }

  /// The dispatcher of the actor runs the task, or one round of it.
  pub(super) fn run(&self) {
    let Self { repeats, task, progress, .. } = self.clone();
    self
      .executor
      .execute(Box::new(move || {
        let goes_on = repeats && task.run_repeating() == RepeatControl::Continue;
        if !repeats {
          task.run();
        }
        progress.over.fetch_or(!goes_on, Ordering::SeqCst);
      }))
      .expect("the executor takes the task");
  }

  /// Whether the scheduler still has to take the task.
  pub(super) fn waits(&self) -> bool {
    self.stands() && !self.progress.taken.load(Ordering::SeqCst)
  }

  /// Whether nobody has cancelled the task and it has not run for the last
  /// time.
  pub(super) fn stands(&self) -> bool {
    !self.progress.cancelled.load(Ordering::SeqCst) && !self.progress.over.load(Ordering::SeqCst)
  }
}

/// Keeps its tasks in the order in which they were scheduled.
#[derive(Default)]
pub(super) struct HeldScheduler(Mutex<Vec<Reservation>>);

impl HeldScheduler {
  /// Returns the FSM timers in booking order. Dispatcher shutdown shares the
  /// named timer's one-second delay but runs on close (`AbstractDispatcher.scala:287`).
  pub(super) fn reservations(&self) -> Vec<Reservation> {
    let mut reservations = self.0.lock().unwrap().clone();
    reservations.retain(|reservation| !reservation.task.runs_on_close());
    reservations
  }

  fn hold(
    &self,
    delay: Duration,
    repeats: bool,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Arc<dyn Cancellable> {
    let progress = Arc::new(Progress::default());
    self.0.lock().unwrap().push(Reservation { delay, repeats, task, executor, progress: Arc::clone(&progress) });
    progress
  }
}

impl Scheduler for HeldScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(self.hold(delay, false, task, executor))
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(self.hold(initial_delay, true, task, executor))
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(self.hold(initial_delay, true, task, executor))
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}
