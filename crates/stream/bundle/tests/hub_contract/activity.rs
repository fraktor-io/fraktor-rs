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

//! Counts the runs that the pools of a system have, so that a replay knows when nothing is left to
//! run.

use std::{
  result,
  sync::{Arc, Condvar, Mutex, MutexGuard},
  time::Duration,
};

use fraktor_actor_port::{
  executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable,
};

#[derive(Default)]
struct Work {
  /// Runs that a pool has got and that have not ended.
  runs: usize,
  /// Those of them that wait for the walk.
  held: usize,
}

/// The runs of all pools of a system. A pool has more threads than runs that wait for the walk, so
/// every other run gets a thread.
#[derive(Default)]
pub(crate) struct Activity {
  work: Mutex<Work>,
  changed: Condvar,
}

impl Activity {
  fn work(&self) -> MutexGuard<'_, Work> {
    self.work.lock().expect("no thread panics while it counts")
  }

  fn update(&self, change: impl FnOnce(&mut Work)) {
    change(&mut self.work());
    self.changed.notify_all();
  }

  /// The current run is about to wait for the walk.
  pub(crate) fn hold(&self) {
    self.update(|work| work.held += 1);
  }

  /// A run that waits for the walk is about to go on.
  pub(crate) fn release(&self) {
    self.update(|work| work.held -= 1);
  }

  /// Returns once only the walk can make the system go on. A run that hands on work does so before
  /// it ends, so the count never drops too early. `limit` is for a system that never rests, which
  /// is an error.
  pub(crate) fn await_rest(&self, limit: Duration) {
    let (work, waited) = self
      .changed
      .wait_timeout_while(self.work(), limit, |work| work.runs != work.held)
      .expect("no thread panics while it counts");
    let left = work.runs - work.held;
    drop(work);
    assert!(!waited.timed_out(), "the pools never come to rest, {left} runs are left");
  }
}

/// Counts the runs of the executors that `pool` makes.
pub(crate) struct CountingFactory {
  pub(crate) pool: Arc<dyn DispatcherExecutorFactory>,
  pub(crate) activity: Arc<Activity>,
}

impl CountingFactory {
  fn counting(&self, executor: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    Box::new(CountingExecutor { executor, activity: self.activity.clone() })
  }
}

impl DispatcherExecutorFactory for CountingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.counting(self.pool.create(name))
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.counting(self.pool.create_with_settings(name, settings))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.counting(self.pool.create_pinned(name))
  }
}

struct CountingExecutor {
  executor: Box<dyn DispatcherExecutor>,
  activity: Arc<Activity>,
}

impl CountingExecutor {
  fn count(&self, run: Runnable) -> Runnable {
    self.activity.update(|work| work.runs += 1);
    let counted = CountedRun(self.activity.clone());
    Runnable::new(move || {
      run.run();
      drop(counted);
    })
  }
}

impl DispatcherExecutor for CountingExecutor {
  fn execute(&self, task: Runnable) -> result::Result<(), RejectedExecution> {
    self.executor.execute(self.count(task))
  }

  fn offer(&self, task: Runnable) -> result::Result<Option<Runnable>, RejectedExecution> {
    self.executor.offer(self.count(task))
  }

  fn is_at_full_throttle(&self) -> bool {
    self.executor.is_at_full_throttle()
  }

  fn shutdown(&self) {
    self.executor.shutdown();
  }
}

/// Is dropped when the run has ended, or when the executor gives it up.
struct CountedRun(Arc<Activity>);

impl Drop for CountedRun {
  fn drop(&mut self) {
    self.0.update(|work| work.runs -= 1);
  }
}
