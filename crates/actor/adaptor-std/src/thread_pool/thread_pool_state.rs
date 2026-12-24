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

//! The tasks and the threads of a [`ThreadPoolExecutor`](super::ThreadPoolExecutor).

use std::{
  collections::{BTreeMap, VecDeque},
  fmt, io,
  time::Duration,
};

use fraktor_actor_port::RejectedExecution;

use super::{thread_pool_config::ThreadPoolConfig, thread_pool_decision::ThreadCount, worker_loop::Task};

#[cfg(test)]
#[path = "thread_pool_state_test.rs"]
mod tests;

/// What a thread does after a look at the queue.
pub(super) enum Next {
  Run(Task),
  /// Sleep until there is something to do, for at most the time given.
  Sleep(Option<Duration>),
  End,
}

/// What happened to a submitted task under the pool's lock.
pub(super) enum SubmitOutcome {
  /// A new worker thread was started with this task handed to it.
  Started,
  /// The task was pushed to the queue; one sleeping worker should be notified.
  Queued,
  /// The bounded queue and maximum pool size are both full; the caller runs
  /// the task directly (`SaneRejectedExecutionHandler`,
  /// `ThreadPoolBuilder.scala:316-321`).
  RunOnCaller(Task),
}

impl fmt::Debug for SubmitOutcome {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Started => f.write_str("Started"),
      | Self::Queued => f.write_str("Queued"),
      | Self::RunOnCaller(_) => f.write_str("RunOnCaller(..)"),
    }
  }
}

/// The state of a pool. Each method is one step under the pool's lock.
///
/// A thread is known by its number, the `<n>` of its name.
pub(super) struct ThreadPoolState {
  config: ThreadPoolConfig,
  /// The task each new thread was started for, until the thread begins it.
  handed: BTreeMap<u64, Task>,
  queue: VecDeque<Task>,
  threads: ThreadCount,
  live_threads: usize,
  /// The number of the newest thread.
  newest: u64,
  shutdown: bool,
}

impl ThreadPoolState {
  pub(super) const fn new(config: ThreadPoolConfig) -> Self {
    Self {
      config,
      handed: BTreeMap::new(),
      queue: VecDeque::new(),
      threads: ThreadCount::NONE,
      live_threads: 0,
      newest: 0,
      shutdown: false,
    }
  }

  pub(super) const fn is_shutdown(&self) -> bool {
    self.shutdown
  }

  pub(super) const fn shut_down(&mut self) {
    self.shutdown = true;
  }

  pub(super) const fn is_at_full_throttle(&self) -> bool {
    self.threads.is_full()
  }

  /// Takes `task`. While the pool grows up to its core, the task gets a thread
  /// of its own, also beside an idle one. After that it waits in the queue when
  /// room remains. When a bounded queue is full, the pool grows up to
  /// `max-pool-size` (`AbstractDispatcher.scala:567-593`), and once full it
  /// hands the task back to run on the calling thread
  /// (`SaneRejectedExecutionHandler`, `ThreadPoolBuilder.scala:316-321`).
  ///
  /// `start` starts the thread with the number it gets. When the operating system
  /// refuses that thread, the task goes back with the reason, also when the pool has
  /// other threads.
  pub(super) fn submit(
    &mut self,
    task: Task,
    start: impl FnOnce(u64) -> io::Result<()>,
  ) -> Result<SubmitOutcome, RejectedExecution> {
    if self.shutdown {
      return Err(RejectedExecution::new(task));
    }
    if self.threads.starts_thread(self.config.core()) {
      return self.spawn_with_task(task, start);
    }
    let queue_full = self.config.task_queue_size().is_some_and(|cap| self.queue.len() >= cap.get());
    if !queue_full {
      self.queue.push_back(task);
      return Ok(SubmitOutcome::Queued);
    }
    if self.live_threads < self.config.effective_max_pool_size() {
      return self.spawn_with_task(task, start);
    }
    Ok(SubmitOutcome::RunOnCaller(task))
  }

  fn spawn_with_task(
    &mut self,
    task: Task,
    start: impl FnOnce(u64) -> io::Result<()>,
  ) -> Result<SubmitOutcome, RejectedExecution> {
    let number = self.next_number();
    if let Err(error) = start(number) {
      return Err(RejectedExecution::new(task).with_cause(Box::new(error)));
    }
    self.threads = self.threads.added();
    self.live_threads += 1;
    self.handed.insert(number, task);
    Ok(SubmitOutcome::Started)
  }

  /// Gives the next thread its number. A thread that does not start uses one up too,
  /// because Pekko's factory counts before the start (`ThreadPoolBuilder.scala:251`).
  const fn next_number(&mut self) -> u64 {
    self.newest += 1;
    self.newest
  }

  /// The thread `number` begins. One that takes the place of a panicked thread
  /// has no task of its own.
  pub(super) fn begin(&mut self, number: u64) -> Next {
    match self.handed.remove(&number) {
      | Some(task) => self.run(task),
      | None => self.look(false),
    }
  }

  /// The task of a thread has ended.
  pub(super) fn finish(&mut self) -> Next {
    self.threads = self.threads.vacated();
    self.look(false)
  }

  /// A thread without a task looks for one. `timed_out` says that it slept as
  /// long as it may.
  pub(super) fn look(&mut self, timed_out: bool) -> Next {
    if let Some(task) = self.queue.pop_front() {
      return self.run(task);
    }
    let may_expire = self.threads.may_expire(self.config.core(), self.config.allows_core_timeout());
    if self.shutdown || (timed_out && may_expire) {
      self.threads = self.threads.removed();
      self.live_threads -= 1;
      return Next::End;
    }
    Next::Sleep(may_expire.then(|| self.config.keep_alive_time()))
  }

  fn run(&mut self, task: Task) -> Next {
    self.threads = self.threads.occupied();
    Next::Run(task)
  }

  /// Whether a sleeping thread has nothing to do.
  pub(super) fn is_quiet(&self) -> bool {
    self.queue.is_empty() && !self.shutdown
  }

  /// The task of a thread has panicked, and the thread ends. `start` starts another
  /// one in its place, unless the pool was shut down and no task waits. When the
  /// operating system refuses that thread, the pool has one thread less.
  pub(super) fn replace(&mut self, start: impl FnOnce(u64) -> io::Result<()>) -> io::Result<()> {
    self.threads = self.threads.vacated();
    if self.shutdown && self.queue.is_empty() {
      self.threads = self.threads.removed();
      self.live_threads -= 1;
      return Ok(());
    }
    let started = start(self.next_number());
    if started.is_err() {
      self.threads = self.threads.removed();
      self.live_threads -= 1;
    }
    started
  }
}
