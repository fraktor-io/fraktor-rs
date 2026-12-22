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

//! A fixed pool of named threads that runs the tasks a dispatcher hands it.

use std::any::Any;
use std::collections::VecDeque;
use std::io;
use std::num::NonZeroUsize;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;

use fraktor_actor_port::{DispatcherExecutor, RejectedExecution};

#[cfg(test)]
#[path = "thread_pool_executor_test.rs"]
mod tests;

type Task = Box<dyn FnOnce() + Send>;

/// A [`DispatcherExecutor`] with a fixed number of threads that take tasks
/// from one queue, first in, first out.
///
/// Mirrors the `ThreadPoolExecutor` that Pekko's `thread-pool-executor`
/// builds with `fixed-pool-size` (`ThreadPoolBuilder.scala`), and the one
/// thread of a `PinnedDispatcher` (`PinnedDispatcher.scala`). The threads
/// are named `<name>-<n>`, counting from 1, as Pekko's
/// `MonitorableThreadFactory` names them (`ThreadPoolBuilder.scala:251`); a
/// dispatcher passes `<system name>-<dispatcher id>` as `name`.
///
/// A task that panics ends its thread, and the pool starts a new one in its
/// place, with the next number, while there is work for it, as
/// `java.util.concurrent.ThreadPoolExecutor` replaces a worker that a task's
/// exception ends. The panic's payload is dropped only after the new thread
/// has started, because its drop may wait for a task still queued. When the
/// operating system refuses the new thread, the old one goes on and keeps
/// the payload until it ends, so that no task the pool took is left without
/// a thread. After
/// [`shutdown`](DispatcherExecutor::shutdown), the pool refuses new tasks;
/// its threads finish the tasks already queued and then end. Dropping the
/// pool shuts it down.
pub struct ThreadPoolExecutor {
  shared: Arc<Shared>,
}

struct Shared {
  name: String,
  state: Mutex<State>,
  available: Condvar,
  started: AtomicU64,
}

struct State {
  tasks: VecDeque<Task>,
  shutdown: bool,
}

impl ThreadPoolExecutor {
  /// Starts `threads` threads named `<name>-1` to `<name>-<threads>`.
  ///
  /// # Panics
  ///
  /// Panics when the operating system refuses to start a thread, after the
  /// threads already started have been told to end, and when `name`
  /// contains a NUL byte, which a thread's name cannot hold.
  pub fn new(name: &str, threads: NonZeroUsize) -> Self {
    assert!(!name.contains('\0'), "the name of a thread pool cannot contain a NUL byte: {name:?}");
    let pool = Self {
      shared: Arc::new(Shared {
        name: name.to_owned(),
        state: Mutex::new(State { tasks: VecDeque::new(), shutdown: false }),
        available: Condvar::new(),
        started: AtomicU64::new(0),
      }),
    };
    for _ in 0..threads.get() {
      // A panic here drops `pool`, which shuts down the threads started so far.
      if let Err(error) = Shared::start_thread(&pool.shared) {
        panic!("failed to start a thread of {name}: {error}");
      }
    }
    pool
  }
}

impl DispatcherExecutor for ThreadPoolExecutor {
  fn execute(&self, task: Task) -> Result<(), RejectedExecution> {
    let mut state = self.shared.lock();
    if state.shutdown {
      return Err(RejectedExecution::new(task));
    }
    state.tasks.push_back(task);
    drop(state);
    self.shared.available.notify_one();
    Ok(())
  }

  fn shutdown(&self) {
    self.shared.lock().shutdown = true;
    self.shared.available.notify_all();
  }
}

impl Drop for ThreadPoolExecutor {
  fn drop(&mut self) {
    self.shutdown();
  }
}

impl Shared {
  fn lock(&self) -> MutexGuard<'_, State> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn start_thread(shared: &Arc<Self>) -> io::Result<()> {
    let number = shared.started.fetch_add(1, Ordering::Relaxed) + 1;
    let worker = Arc::clone(shared);
    thread::Builder::new().name(format!("{}-{number}", shared.name)).spawn(move || worker.work()).map(drop)
  }

  /// Runs tasks until the pool is shut down and no task is left. After a
  /// task panics, the thread ends and a new one takes its place while there
  /// is work for it.
  /// When the operating system refuses the new thread, this one goes on, so
  /// that the tasks the pool took still run.
  fn work(self: Arc<Self>) {
    // The panic hook has already reported each panic. A payload's drop may
    // wait for a task still queued, so this thread keeps the payloads until
    // it has handed over or the queue is done.
    let mut payloads = Vec::new();
    while let Some(task) = self.take() {
      let Err(payload) = panic::catch_unwind(AssertUnwindSafe(task)) else {
        continue;
      };
      payloads.push(payload);
      if self.needs_a_thread() && Self::start_thread(&self).is_ok() {
        break;
      }
    }
    payloads.into_iter().for_each(discard);
  }

  /// Whether a thread is still needed: the pool takes tasks, or tasks wait.
  fn needs_a_thread(&self) -> bool {
    let state = self.lock();
    !state.shutdown || !state.tasks.is_empty()
  }

  /// Waits for the next task. Returns `None` once the pool is shut down and
  /// no task is left.
  fn take(&self) -> Option<Task> {
    let mut state = self.lock();
    loop {
      if let Some(task) = state.tasks.pop_front() {
        return Some(task);
      }
      if state.shutdown {
        return None;
      }
      state = self.available.wait(state).unwrap_or_else(|poisoned| poisoned.into_inner());
    }
  }
}

/// Drops a panic's payload. A panic in its drop stops here, so that the
/// payloads after it are still dropped.
fn discard(payload: Box<dyn Any + Send>) {
  drop(panic::catch_unwind(AssertUnwindSafe(|| drop(payload))));
}
