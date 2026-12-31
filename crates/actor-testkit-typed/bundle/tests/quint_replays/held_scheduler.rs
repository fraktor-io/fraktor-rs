// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A scheduler whose tasks run only when a test says so.

use std::{
  result,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, PoisonError,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};

type Reserved = (Duration, Arc<HeldTask>);
/// What the next call for a task with this delay does before it goes on.
type Hook = Arc<Mutex<Option<(Duration, Box<dyn FnOnce() + Send>)>>>;

/// The text of the panic of a stuck task.
pub(crate) const CANCEL_PANIC: &str = "the task cannot be cancelled, it panics (expected)";

/// The text of the panic of a scheduler that takes no more tasks.
pub(crate) const SCHEDULE_PANIC: &str = "the scheduler takes no more tasks, it panics (expected)";

/// Keeps every task, and notes which of them have been cancelled.
#[derive(Clone, Default)]
pub(crate) struct HeldScheduler {
  reserved: Arc<Mutex<Vec<Reserved>>>,
  stuck_delay: Option<Duration>,
  /// The delay of the tasks that it takes only so many of.
  limit: Option<(Duration, usize)>,
  on_cancel: Hook,
  on_schedule: Hook,
}

struct HeldTask {
  delay: Duration,
  task: Arc<dyn SchedulerTask>,
  is_cancelled: AtomicBool,
  is_stuck: bool,
  on_cancel: Hook,
}

fn arm(hook: &Hook, delay: Duration, body: impl FnOnce() + Send + 'static) {
  *hook.lock().unwrap_or_else(PoisonError::into_inner) = Some((delay, Box::new(body)));
}

fn run_hook(hook: &Hook, delay: Duration) {
  let armed = hook.lock().unwrap_or_else(PoisonError::into_inner).take_if(|(of_task, _)| *of_task == delay);
  if let Some((_, body)) = armed {
    body();
  }
}

impl Cancellable for HeldTask {
  fn cancel(&self) -> bool {
    let is_first = !self.is_cancelled.swap(true, Ordering::SeqCst);
    run_hook(&self.on_cancel, self.delay);
    assert!(!self.is_stuck, "{CANCEL_PANIC}");
    is_first
  }

  fn is_cancelled(&self) -> bool {
    self.is_cancelled.load(Ordering::SeqCst)
  }
}

impl HeldScheduler {
  /// A scheduler whose tasks with `delay` panic as they are cancelled.
  pub(crate) fn stuck_at(delay: Duration) -> Self {
    Self { stuck_delay: Some(delay), ..Self::default() }
  }

  /// A scheduler that takes `count` tasks with `delay`, and panics at the next one.
  pub(crate) fn full_behind(delay: Duration, count: usize) -> Self {
    Self { limit: Some((delay, count)), ..Self::default() }
  }

  /// Lets the next `cancel()` of a task with `delay` run `body`.
  pub(crate) fn arm_cancel(&self, delay: Duration, body: impl FnOnce() + Send + 'static) {
    arm(&self.on_cancel, delay, body);
  }

  /// Lets the next start of a task with `delay` run `body` before the scheduler takes that task.
  pub(crate) fn arm_schedule(&self, delay: Duration, body: impl FnOnce() + Send + 'static) {
    arm(&self.on_schedule, delay, body);
  }

  fn reserved_with(&self, delay: Duration) -> Vec<Arc<HeldTask>> {
    let reserved = self.reserved.lock().unwrap_or_else(PoisonError::into_inner);
    reserved.iter().filter(|(of_task, _)| *of_task == delay).map(|(_, task)| Arc::clone(task)).collect()
  }

  /// Returns how many tasks with `delay` have been cancelled.
  pub(crate) fn cancelled(&self, delay: Duration) -> usize {
    self.reserved_with(delay).iter().filter(|task| task.is_cancelled()).count()
  }

  /// Runs every task with `delay` that nobody has cancelled, on this thread.
  pub(crate) fn elapse(&self, delay: Duration) {
    for held in self.reserved_with(delay).iter().filter(|held| !held.is_cancelled()) {
      held.task.run();
    }
  }
}

impl Scheduler for HeldScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    run_hook(&self.on_schedule, delay);
    if let Some((limited, count)) = self.limit {
      assert!(limited != delay || self.reserved_with(delay).len() < count, "{SCHEDULE_PANIC}");
    }
    let held = Arc::new(HeldTask {
      delay,
      task,
      is_cancelled: AtomicBool::new(false),
      is_stuck: self.stuck_delay == Some(delay),
      on_cancel: Arc::clone(&self.on_cancel),
    });
    self.reserved.lock().unwrap_or_else(PoisonError::into_inner).push((delay, Arc::clone(&held)));
    Ok(held)
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(interval, task, executor)
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}
