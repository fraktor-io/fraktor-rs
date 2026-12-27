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
  num::NonZeroUsize,
  sync::Arc,
  time::Duration,
};

use fraktor_actor_port::{
  thread::{NoThread, ThreadNumbers},
  ExecutionFailure, RejectedExecution,
};

use super::{
  look_decision::LookDecision, submit_decision::SubmitDecision, thread_pool_config::ThreadPoolConfig,
  thread_pool_decision::ThreadCount, worker_loop::Task,
};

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
  /// A new worker thread was started. It has this task, or takes the oldest one of the queue.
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
  handed: BTreeMap<usize, Task>,
  queue: VecDeque<Task>,
  threads: ThreadCount,
  /// Gives the next thread its number. A thread that does not start uses one up too,
  /// because Pekko's factory counts before the start (`ThreadPoolBuilder.scala:251`).
  numbers: Arc<dyn ThreadNumbers>,
  shutdown: bool,
}

impl ThreadPoolState {
  pub(super) const fn new(config: ThreadPoolConfig, numbers: Arc<dyn ThreadNumbers>) -> Self {
    Self {
      config,
      handed: BTreeMap::new(),
      queue: VecDeque::new(),
      threads: ThreadCount::NONE,
      numbers,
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
  /// other threads. A pool with a core of 0 has put the task into its queue before, so
  /// it keeps the task there and says so. The next thread runs it first, as in the
  /// published `pekko-actor` 2.0.0 (`AbstractDispatcher.scala:527-537, 582-593`).
  pub(super) fn submit(
    &mut self,
    task: Task,
    start: impl FnOnce(usize) -> io::Result<()>,
  ) -> Result<SubmitOutcome, ExecutionFailure> {
    let queue_cap = self.config.task_queue_size().map(NonZeroUsize::get);
    match self.threads.decide_submit(
      self.shutdown,
      self.config.core(),
      self.config.effective_max_pool_size(),
      self.queue.len(),
      queue_cap,
    ) {
      | SubmitDecision::Rejected => Err(RejectedExecution::new(task).into()),
      | SubmitDecision::StartThread => self.spawn_with_task(task, start),
      | SubmitDecision::QueueAndStartThread => {
        self.queue.push_back(task);
        start(self.numbers.next_number()).map_err(|error| NoThread::new(Box::new(error)))?;
        self.threads = self.threads.added();
        Ok(SubmitOutcome::Started)
      },
      | SubmitDecision::Queue => {
        self.queue.push_back(task);
        Ok(SubmitOutcome::Queued)
      },
      | SubmitDecision::RunOnCaller => Ok(SubmitOutcome::RunOnCaller(task)),
    }
  }

  fn spawn_with_task(
    &mut self,
    task: Task,
    start: impl FnOnce(usize) -> io::Result<()>,
  ) -> Result<SubmitOutcome, ExecutionFailure> {
    let number = self.numbers.next_number();
    if let Err(error) = start(number) {
      return Err(RejectedExecution::new(task).with_cause(Box::new(error)).into());
    }
    self.threads = self.threads.added();
    self.handed.insert(number, task);
    Ok(SubmitOutcome::Started)
  }

  /// The thread `number` begins. One that takes the place of a panicked thread, or the
  /// first one of a pool with a core of 0, has no task of its own.
  pub(super) fn begin(&mut self, number: usize) -> Next {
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
    let waits = !self.queue.is_empty();
    let (core, core_timeout) = (self.config.core(), self.config.allows_core_timeout());
    match self.threads.decide_look(waits, self.shutdown, timed_out, core, core_timeout) {
      | LookDecision::Run => {
        let task = self.queue.pop_front().expect("a task waits");
        self.run(task)
      },
      | LookDecision::End => {
        self.threads = self.threads.removed();
        Next::End
      },
      | LookDecision::SleepForKeepAlive => Next::Sleep(Some(self.config.keep_alive_time())),
      | LookDecision::Sleep => Next::Sleep(None),
    }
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
  pub(super) fn replace(&mut self, start: impl FnOnce(usize) -> io::Result<()>) -> io::Result<()> {
    self.threads = self.threads.vacated();
    if self.shutdown && self.queue.is_empty() {
      self.threads = self.threads.removed();
      return Ok(());
    }
    let started = start(self.numbers.next_number());
    if started.is_err() {
      self.threads = self.threads.removed();
    }
    started
  }
}
