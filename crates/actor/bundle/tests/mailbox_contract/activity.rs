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

//! Tells when a system has nothing left to do by itself, so that a replay needs no time limit to
//! see that nothing more comes.

use std::{
  collections::HashMap,
  io,
  sync::{Arc, Condvar, Mutex, MutexGuard},
  thread::{self, ThreadId},
  time::Duration,
};

use fraktor_actor_port::{
  executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable,
};
use quint_connect::Result;

#[derive(Default)]
struct PoolWork {
  threads: usize,
  /// Runs that wait for a thread.
  waiting: usize,
  running: Vec<ThreadId>,
}

#[derive(Default)]
struct Work {
  pools: Vec<PoolWork>,
  /// How often each thread has waited for an answer of the replay, less the answers it was sent.
  unanswered: HashMap<ThreadId, i64>,
}

impl Work {
  /// Every run waits for the replay, and those without a thread cannot get one before that.
  fn is_at_rest(&self) -> bool {
    self.pools.iter().all(|pool| {
      let held = |thread| self.unanswered.get(thread).is_some_and(|count| *count > 0);
      pool.running.iter().all(held) && (pool.waiting == 0 || pool.running.len() == pool.threads)
    })
  }
}

/// The runs that a system has handed to its pools, and which of them wait for the replay.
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

  /// The current thread is about to wait for an answer of the replay.
  pub(crate) fn waits_for_answer(&self) {
    self.update(|work| *work.unanswered.entry(thread::current().id()).or_default() += 1);
  }

  /// The replay is about to answer `thread`.
  pub(crate) fn answers(&self, thread: ThreadId) {
    self.update(|work| *work.unanswered.entry(thread).or_default() -= 1);
  }

  /// Returns once only the replay can make the system go on. Every report has been sent by then.
  /// `limit` is for a system that never rests, which is an error.
  pub(crate) fn await_rest(&self, limit: Duration) -> Result<()> {
    let (_work, waited) = self
      .changed
      .wait_timeout_while(self.work(), limit, |work| !work.is_at_rest())
      .expect("no thread panics while it counts");
    if waited.timed_out() {
      return Err(io::Error::other("the system never comes to rest").into());
    }
    Ok(())
  }
}

/// Makes the executors of `pool`, and counts the runs they get.
pub(crate) struct CountingFactory {
  pub(crate) pool: Arc<dyn DispatcherExecutorFactory>,
  pub(crate) threads: usize,
  pub(crate) activity: Arc<Activity>,
}

impl CountingFactory {
  fn counting(&self, executor: Box<dyn DispatcherExecutor>, threads: usize) -> Box<dyn DispatcherExecutor> {
    let mut work = self.activity.work();
    work.pools.push(PoolWork { threads, ..PoolWork::default() });
    let runs = Runs { pool: work.pools.len() - 1, activity: self.activity.clone() };
    Box::new(CountingExecutor { executor, runs })
  }
}

impl DispatcherExecutorFactory for CountingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.counting(self.pool.create(name), self.threads)
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.counting(self.pool.create_with_settings(name, settings), self.threads)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.counting(self.pool.create_pinned(name), 1)
  }
}

#[derive(Clone)]
struct Runs {
  pool: usize,
  activity: Arc<Activity>,
}

impl Runs {
  fn count(&self, run: Runnable) -> Runnable {
    self.activity.update(|work| work.pools[self.pool].waiting += 1);
    let waiting = Waiting(self.clone());
    Runnable::new(move || {
      let running = waiting.begin();
      run.run();
      drop(running);
    })
  }
}

/// A run without a thread. It is dropped when the run begins, or when the executor gives it up.
struct Waiting(Runs);

impl Waiting {
  fn begin(self) -> Running {
    let running = Running(self.0.clone());
    running.0.activity.update(|work| work.pools[running.0.pool].running.push(thread::current().id()));
    running
  }
}

impl Drop for Waiting {
  fn drop(&mut self) {
    self.0.activity.update(|work| work.pools[self.0.pool].waiting -= 1);
  }
}

struct Running(Runs);

impl Drop for Running {
  fn drop(&mut self) {
    self.0.activity.update(|work| {
      let running = &mut work.pools[self.0.pool].running;
      let position = running.iter().position(|thread| *thread == thread::current().id());
      running.swap_remove(position.expect("the run began on this thread"));
    });
  }
}

struct CountingExecutor {
  executor: Box<dyn DispatcherExecutor>,
  runs: Runs,
}

impl DispatcherExecutor for CountingExecutor {
  fn execute(&self, task: Runnable) -> std::result::Result<(), RejectedExecution> {
    self.executor.execute(self.runs.count(task))
  }

  fn offer(&self, task: Runnable) -> std::result::Result<Option<Runnable>, RejectedExecution> {
    self.executor.offer(self.runs.count(task))
  }

  fn is_at_full_throttle(&self) -> bool {
    self.executor.is_at_full_throttle()
  }

  fn shutdown(&self) {
    self.executor.shutdown();
  }
}
