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

//! A pool of named threads that grows and shrinks with the tasks a dispatcher
//! hands it.

use std::{
  io,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
  thread,
  time::Duration,
};

use fraktor_actor_port::{
  thread::ThreadNumbers, DispatcherExecutor, ExecutionFailure, PanicPayload, RejectedExecution,
};

use super::{
  thread_pool_config::ThreadPoolConfig,
  thread_pool_state::{Next, SubmitOutcome, ThreadPoolState},
  worker_loop::{report_uncaught, run_tasks, Failed, Task},
};
use crate::thread_numbers::OwnThreadNumbers;

#[cfg(test)]
#[path = "thread_pool_executor_test.rs"]
mod tests;

/// A [`DispatcherExecutor`] that starts threads when tasks come and ends the
/// ones that stay idle.
///
/// Plays the part of the `ThreadPoolExecutor` that Pekko makes for a
/// `thread-pool-executor` (`AbstractDispatcher.scala:513-549`) and for the one
/// thread of a `PinnedDispatcher` (`PinnedDispatcher.scala:39-41`), with a queue
/// that takes every task (`task-queue-size = -1`):
///
/// - A new pool has no thread. While it has fewer than its core ([`ThreadPoolConfig`]), each task
///   gets a new thread, also when another one is idle. After that the tasks wait in one queue,
///   first in, first out.
/// - A thread that stays idle for the keep-alive time ends. The threads of the core do so only
///   while the core may time out.
/// - The threads are named `<name>-<n>`, as Pekko's `MonitorableThreadFactory` names them
///   (`ThreadPoolBuilder.scala:251`). A dispatcher passes `<system name>-<dispatcher id>` as `name`.
///   The executors that a factory makes for an actor system count their threads together. A pool
///   made with [`new`](Self::new) counts its own from 1.
/// - A task that panics ends its thread, and the pool starts a new one in its place. The panic's
///   payload is dropped only after that, because its drop may wait for a task still queued.
/// - After [`shutdown`](DispatcherExecutor::shutdown) the pool refuses new tasks, finishes the ones
///   it took, and ends its threads. Dropping the pool shuts it down.
///
/// When the operating system refuses a thread,
/// [`execute`](DispatcherExecutor::execute) hands the task back with the reason, also
/// when the pool has other threads. A pool with a core of 0 keeps the task instead
/// ([`ExecutionFailure::NoThread`]), unless its bounded queue is full. The first thread
/// that starts runs what the pool kept. When the system refuses the one after a panic, the pool
/// tells the panic hook the reason, as if a second task had panicked, and goes on with
/// one thread less. A task that waits then runs on another thread, or once the next
/// task has brought one. After a shutdown no task comes, so without a thread it does
/// not run. It stays in the queue until the pool is dropped, later than the port asks.
pub struct ThreadPoolExecutor {
  shared: Arc<Shared>,
}

struct Shared {
  name: String,
  numbers: Arc<dyn ThreadNumbers>,
  state: Mutex<ThreadPoolState>,
  available: Condvar,
}

impl ThreadPoolExecutor {
  /// Makes a pool that has no thread yet.
  ///
  /// # Panics
  ///
  /// Panics when `name` contains a NUL byte, which a thread's name cannot hold,
  /// and when the core of `config` may time out after a keep-alive time of zero.
  pub fn new(name: &str, config: ThreadPoolConfig) -> Self {
    Self::numbered(name, config, OwnThreadNumbers::shared())
  }

  /// The pool of one thread for an actor of a pinned dispatcher
  /// (`PinnedDispatcher.scala:41`), as `config` describes it, or else as
  /// `ThreadPoolConfig()` does (`Dispatchers.scala:392`).
  pub(crate) fn pinned(name: &str, config: Option<ThreadPoolConfig>, numbers: Arc<dyn ThreadNumbers>) -> Self {
    Self::numbered(name, config.unwrap_or(ThreadPoolConfig::pinned()), numbers)
  }

  /// As [`new`](Self::new), with threads that take their numbers from `numbers`.
  pub(crate) fn numbered(name: &str, config: ThreadPoolConfig, numbers: Arc<dyn ThreadNumbers>) -> Self {
    assert!(!name.contains('\0'), "the name of a thread pool cannot contain a NUL byte: {name:?}");
    config.check();
    let state = Mutex::new(ThreadPoolState::new(config, Arc::clone(&numbers)));
    Self { shared: Arc::new(Shared { name: name.to_owned(), numbers, state, available: Condvar::new() }) }
  }
}

impl DispatcherExecutor for ThreadPoolExecutor {
  /// The lock stays held while a thread starts. If it were free, a task that
  /// comes meanwhile would wait in the queue for a thread that the operating
  /// system may still refuse.
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    if let Some(task) = self.offer(task)? {
      if self.shared.lock().is_shutdown() {
        return Err(RejectedExecution::new(task).into());
      }
      task.run();
    }
    Ok(())
  }

  /// Takes `task` when the pool or its bounded queue has room, or hands it back
  /// as `Ok(Some(task))` without running it when both are full. Rejects tasks
  /// once the pool has been shut down (`ThreadPoolBuilder.scala:316-321`).
  fn offer(&self, task: Task) -> Result<Option<Task>, ExecutionFailure> {
    let outcome = self.shared.lock().submit(task, |number| Shared::start_thread(&self.shared, number))?;
    match outcome {
      | SubmitOutcome::Started => Ok(None),
      | SubmitOutcome::Queued => {
        self.shared.available.notify_one();
        Ok(None)
      },
      | SubmitOutcome::RunOnCaller(task) => Ok(Some(task)),
    }
  }

  /// Mirrors `getActiveCount >= getPoolSize` (`AbstractDispatcher.scala:535`),
  /// which is true while the pool has no thread. A thread counts as active while
  /// it runs a task.
  fn is_at_full_throttle(&self) -> bool {
    self.shared.lock().is_at_full_throttle()
  }

  fn shutdown(&self) {
    self.shared.lock().shut_down();
    self.shared.available.notify_all();
  }
}

impl Drop for ThreadPoolExecutor {
  fn drop(&mut self) {
    self.shutdown();
  }
}

impl Shared {
  fn lock(&self) -> MutexGuard<'_, ThreadPoolState> {
    self.state.lock().unwrap_or_else(PoisonError::into_inner)
  }

  /// Starts the thread `number`, which waits for the lock that the caller holds.
  fn start_thread(shared: &Arc<Self>, number: usize) -> io::Result<()> {
    let worker = Arc::clone(shared);
    let work = move || run_tasks(worker.first(number), || worker.take(), |payload| Self::fail(&worker, payload));
    let started = thread::Builder::new().name(format!("{}-{number}", shared.name)).spawn(work);
    started
      .map(drop)
      .map_err(|error| io::Error::new(error.kind(), format!("failed to start a thread of {}: {error}", shared.name)))
  }

  /// Ends the current thread, whose task panicked with `payload`. A new one has
  /// its place before the system logs the panic.
  fn fail(shared: &Arc<Self>, payload: PanicPayload) -> Failed {
    Self::replace(shared);
    Failed { ends: true, left: report_uncaught(&*shared.numbers, payload) }
  }

  /// Leaves the place of the current thread to a new one.
  fn replace(shared: &Arc<Self>) {
    let replaced = shared.lock().replace(|number| Self::start_thread(shared, number));
    if let Err(error) = replaced {
      // Nobody waits for this thread, so the panic hook is the one to tell.
      drop(panic::catch_unwind(AssertUnwindSafe(|| panic!("{error}"))));
    }
  }

  /// Waits for the first task of the thread `number`.
  fn first(&self, number: usize) -> Option<Task> {
    let mut state = self.lock();
    let next = state.begin(number);
    self.wait(state, next)
  }

  /// Waits for the next task of a thread whose task has ended.
  fn take(&self) -> Option<Task> {
    let mut state = self.lock();
    let next = state.finish();
    self.wait(state, next)
  }

  /// Returns a task to run, or `None` when the thread ends.
  fn wait(&self, mut state: MutexGuard<'_, ThreadPoolState>, mut next: Next) -> Option<Task> {
    loop {
      let limit = match next {
        | Next::Run(task) => return Some(task),
        | Next::End => return None,
        | Next::Sleep(limit) => limit,
      };
      let timed_out;
      (state, timed_out) = self.sleep(state, limit);
      next = state.look(timed_out);
    }
  }

  /// Sleeps until there is something to do or `limit` is over, and returns
  /// whether it is over.
  fn sleep<'state>(
    &self,
    state: MutexGuard<'state, ThreadPoolState>,
    limit: Option<Duration>,
  ) -> (MutexGuard<'state, ThreadPoolState>, bool) {
    let Some(limit) = limit else {
      let woken = self.available.wait_while(state, |state| state.is_quiet());
      return (woken.unwrap_or_else(PoisonError::into_inner), false);
    };
    let woken = self.available.wait_timeout_while(state, limit, |state| state.is_quiet());
    let (state, waited) = woken.unwrap_or_else(PoisonError::into_inner);
    (state, waited.timed_out())
  }
}
