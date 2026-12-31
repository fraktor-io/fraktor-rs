// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A scheduler whose tasks run only when a test says so, one at a time.

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicBool, Ordering::SeqCst},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  scheduler::{Cancellable, RepeatControl, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
  setup::{ActorSystemSetup, SchedulerSetup},
};

/// A longer delay is refused, as the wheel refuses one beyond its range.
const LONGEST: Duration = Duration::from_secs(248 * 24 * 3600);

struct Held {
  delay: Duration,
  repeats: bool,
  task: Arc<dyn SchedulerTask>,
  over: Arc<Handle>,
}

/// Runs at each call of `cancel` for a task.
type OnCancel = Arc<dyn Fn() + Send + Sync>;

/// Whether the task was cancelled, or ran for the last time.
#[derive(Default)]
struct Handle {
  cancelled: AtomicBool,
  spent: AtomicBool,
  on_cancel: Option<OnCancel>,
}

impl Handle {
  fn is_live(&self) -> bool {
    !self.cancelled.load(SeqCst) && !self.spent.load(SeqCst)
  }
}

impl Cancellable for Handle {
  fn cancel(&self) -> bool {
    let cancelled = self.is_live() && !self.cancelled.swap(true, SeqCst);
    if let Some(on_cancel) = &self.on_cancel {
      on_cancel();
    }
    cancelled
  }

  fn is_cancelled(&self) -> bool {
    self.cancelled.load(SeqCst)
  }
}

/// Keeps every task. A test names a task by the delay that it was scheduled with.
#[derive(Clone, Default)]
pub(crate) struct HeldScheduler {
  tasks: Arc<Mutex<Vec<Held>>>,
  on_cancel: Arc<Mutex<BTreeMap<Duration, OnCancel>>>,
}

impl HeldScheduler {
  /// Returns a setup with nothing but this scheduler.
  pub(crate) fn setup(&self) -> ActorSystemSetup {
    let scheduler = self.clone();
    ActorSystemSetup::empty()
      .with_setup(SchedulerSetup::new(move |_, _, _| Arc::new(scheduler.clone()) as Arc<dyn Scheduler>))
  }

  /// Runs `on_cancel` when a task that is scheduled with `delay` from now on is cancelled.
  pub(crate) fn when_cancelled(&self, delay: Duration, on_cancel: impl Fn() + Send + Sync + 'static) {
    self.on_cancel.lock().unwrap().insert(delay, Arc::new(on_cancel));
  }

  /// Returns how many tasks with `delay` still wait for their time.
  pub(crate) fn live(&self, delay: Duration) -> usize {
    self.tasks.lock().unwrap().iter().filter(|held| held.delay == delay && held.over.is_live()).count()
  }

  /// Runs the one live task with `delay`, as the wheel does once its time has come.
  pub(crate) fn run(&self, delay: Duration) {
    assert_eq!(self.live(delay), 1, "one task waits for {delay:?}");
    let (task, repeats, over) = {
      let held = self.tasks.lock().unwrap();
      let held = held.iter().find(|held| held.delay == delay && held.over.is_live()).expect("a live task");
      (held.task.clone(), held.repeats, held.over.clone())
    };
    if repeats {
      let stops = matches!(task.run_repeating(), RepeatControl::Stop);
      over.spent.store(stops, SeqCst);
    } else {
      over.spent.store(true, SeqCst);
      task.run();
    }
  }

  fn hold(
    &self,
    delay: Duration,
    repeats: bool,
    task: Arc<dyn SchedulerTask>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    if delay > LONGEST {
      return Err(ScheduleError::DelayTooLong(format!("{delay:?} is too far in the future")));
    }
    let on_cancel = self.on_cancel.lock().unwrap().get(&delay).cloned();
    let over = Arc::new(Handle { on_cancel, ..Handle::default() });
    self.tasks.lock().unwrap().push(Held { delay, repeats, task, over: over.clone() });
    Ok(over)
  }
}

impl Scheduler for HeldScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.hold(delay, false, task)
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _: Duration,
    task: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.hold(initial_delay, true, task)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _: Duration,
    task: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.hold(initial_delay, true, task)
  }

  fn max_frequency(&self) -> f64 {
    100.0
  }
}
