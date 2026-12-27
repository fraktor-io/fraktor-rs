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

//! A scheduler that hands zero-delay tasks to their executor immediately
//! and runs delayed tasks when the test moves its clock.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_port::Clock;

pub(super) struct Flag(AtomicBool);

impl Cancellable for Flag {
  fn cancel(&self) -> bool {
    !self.0.swap(true, Ordering::AcqRel)
  }

  fn is_cancelled(&self) -> bool {
    self.0.load(Ordering::Acquire)
  }
}

pub(super) struct Entry {
  pub(super) id: usize,
  delay: Duration,
  pub(super) deadline: Duration,
  pub(super) task: Arc<dyn SchedulerTask>,
  pub(super) cancel: Arc<Flag>,
  pub(super) fired: bool,
}

#[derive(Default)]
pub(super) struct State {
  pub(super) now: Duration,
  pub(super) entries: Vec<Entry>,
}

pub(super) type Refusal = Arc<dyn Fn(Duration) -> bool + Send + Sync>;

/// A one-shot scheduler and clock for tests: `advance` moves the clock and
/// runs the tasks that came due, in deadline order, outside its lock.
#[derive(Default)]
pub struct SteppedScheduler {
  pub(super) state: Mutex<State>,
  pub(super) refusal: Mutex<Option<Refusal>>,
}

impl SteppedScheduler {
  pub fn new() -> Arc<Self> {
    Arc::new(Self::default())
  }

  /// The ids and delays of the tasks scheduled so far, in order.
  pub fn scheduled(&self) -> Vec<(usize, Duration)> {
    self.state.lock().unwrap().entries.iter().map(|entry| (entry.id, entry.delay)).collect()
  }

  /// Whether task `id` still waits: neither run nor cancelled.
  pub fn is_pending(&self, id: usize) -> bool {
    let state = self.state.lock().unwrap();
    state.entries.iter().any(|entry| entry.id == id && !entry.fired && !entry.cancel.is_cancelled())
  }
}

impl Clock for SteppedScheduler {
  fn monotonic(&self) -> Duration {
    self.state.lock().unwrap().now
  }
}

impl Scheduler for SteppedScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let refusal = self.refusal.lock().unwrap().clone();
    if refusal.is_some_and(|refuses| refuses(delay)) {
      return Err(ScheduleError::DelayTooLong(format!("{delay:?} is refused")));
    }
    let cancel = Arc::new(Flag(AtomicBool::new(false)));
    let immediate = delay.is_zero();
    {
      let mut state = self.state.lock().unwrap();
      let Some(deadline) = state.now.checked_add(delay) else {
        return Err(ScheduleError::DelayTooLong(format!("{delay:?} is beyond the clock")));
      };
      let id = state.entries.len();
      state.entries.push(Entry {
        id,
        delay,
        deadline,
        task: Arc::clone(&task),
        cancel: Arc::clone(&cancel),
        fired: immediate,
      });
    }
    if immediate {
      executor.execute(Box::new(move || task.run())).expect("the executor takes the task");
    }
    Ok(cancel)
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod("the circuit breaker schedules one-shot tasks only".into()))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod("the circuit breaker schedules one-shot tasks only".into()))
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}
