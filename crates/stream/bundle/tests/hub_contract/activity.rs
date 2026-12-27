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
  cell::Cell,
  result,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Condvar, Mutex, MutexGuard,
  },
  time::Duration,
};

use fraktor_actor_port::{
  executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable,
};

thread_local! {
  /// The current thread is in a run that is counted.
  static IN_RUN: Cell<bool> = const { Cell::new(false) };
}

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

  /// Returns once the run that sets `ended` is over, or once a run waits for the walk.
  fn await_end(&self, ended: &AtomicBool, limit: Duration) {
    let (_work, waited) = self
      .changed
      .wait_timeout_while(self.work(), limit, |work| !ended.load(Ordering::SeqCst) && work.held == 0)
      .expect("no thread panics while it counts");
    assert!(!waited.timed_out(), "the run that this one has started never ends");
  }
}

/// How a run goes on after it has started another one.
#[derive(Clone, Copy)]
pub(crate) enum Pace {
  /// As the threads of the pools happen to run.
  Free,
  /// Only after the other run has ended, or while one waits for the walk. So whoever is woken
  /// overtakes whoever wakes it. `limit` is for a run that never ends, which is an error.
  Overtaken { limit: Duration },
}

/// Counts the runs of the executors that `pool` makes.
pub(crate) struct CountingFactory {
  pub(crate) pool: Arc<dyn DispatcherExecutorFactory>,
  pub(crate) activity: Arc<Activity>,
  pub(crate) pace: Pace,
}

impl CountingFactory {
  fn counting(&self, executor: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    Box::new(CountingExecutor { executor, activity: self.activity.clone(), pace: self.pace })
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
  pace: Pace,
}

impl CountingExecutor {
  /// Returns the counted run and what tells that it is over.
  fn count(&self, run: Runnable) -> (Runnable, Arc<AtomicBool>) {
    self.activity.update(|work| work.runs += 1);
    let ended = Arc::new(AtomicBool::new(false));
    let counted = CountedRun { activity: self.activity.clone(), ended: ended.clone() };
    let run = Runnable::new(move || {
      let outer = IN_RUN.replace(true);
      run.run();
      IN_RUN.set(outer);
      drop(counted);
    });
    (run, ended)
  }
}

impl DispatcherExecutor for CountingExecutor {
  fn execute(&self, task: Runnable) -> result::Result<(), RejectedExecution> {
    let (run, ended) = self.count(task);
    self.executor.execute(run)?;
    if let Pace::Overtaken { limit } = self.pace {
      if IN_RUN.get() {
        self.activity.await_end(&ended, limit);
      }
    }
    Ok(())
  }

  fn offer(&self, task: Runnable) -> result::Result<Option<Runnable>, RejectedExecution> {
    self.executor.offer(self.count(task).0)
  }

  fn is_at_full_throttle(&self) -> bool {
    self.executor.is_at_full_throttle()
  }

  fn shutdown(&self) {
    self.executor.shutdown();
  }
}

/// Is dropped when the run has ended, or when the executor gives it up.
struct CountedRun {
  activity: Arc<Activity>,
  ended: Arc<AtomicBool>,
}

impl Drop for CountedRun {
  fn drop(&mut self) {
    self.activity.update(|work| {
      work.runs -= 1;
      self.ended.store(true, Ordering::SeqCst);
    });
  }
}
