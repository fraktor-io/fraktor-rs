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

//! A fixed pool of named threads whose workers keep what they submit close.

use std::cell::Cell;
use std::io;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;

use fraktor_actor_port::{DispatcherExecutor, RejectedExecution};

use super::fork_join_state::ForkJoinState;
use super::worker_loop::{run_tasks, Task};

#[cfg(test)]
#[path = "fork_join_executor_test.rs"]
mod tests;

/// Tells the pools of a process apart, so that a worker of one pool counts as
/// outside another.
static NEXT_POOL: AtomicU64 = AtomicU64::new(0);

thread_local! {
  /// The pool this thread works for, and its slot there.
  static WORKER: Cell<Option<(u64, usize)>> = const { Cell::new(None) };
}

/// A [`DispatcherExecutor`] with a fixed number of threads, each with a queue
/// of its own for the tasks its callbacks submit.
///
/// Plays the part of the `fork-join-executor` of Pekko's default and internal
/// dispatchers with `task-peeking-mode = "FIFO"` (`reference.conf:388-400`,
/// `476-490`, `643-653`). A task submitted from outside the pool waits in a
/// queue all workers share. Every queue is first in, first out, and every
/// task can run on every worker:
///
/// - A worker claims from its own queue first. While other work waits it does
///   so at most three times in a row, and then claims the oldest task of the
///   other queues, so that neither outside tasks nor the ones a blocked
///   worker submitted starve behind actors that keep telling themselves.
/// - A submission wakes a sleeping worker, also when it comes from a callback
///   that goes on to wait for it. It wakes none when as many woken workers are
///   still on their way as tasks wait.
///
/// Threads are named, replaced after a panic, and ended by
/// [`shutdown`](DispatcherExecutor::shutdown) or the drop of the pool as those
/// of a [`ThreadPoolExecutor`](super::ThreadPoolExecutor) are. The replacement
/// of a thread takes over its queue.
pub struct ForkJoinExecutor {
  shared: Arc<Shared>,
}

struct Shared {
  id: u64,
  name: String,
  state: Mutex<ForkJoinState>,
  available: Condvar,
  started: AtomicU64,
}

impl ForkJoinExecutor {
  /// Starts `threads` threads named `<name>-1` to `<name>-<threads>`.
  ///
  /// # Panics
  ///
  /// Panics when the operating system refuses to start a thread, after the
  /// threads already started have been told to end, and when `name`
  /// contains a NUL byte, which a thread's name cannot hold.
  pub fn new(name: &str, threads: NonZeroUsize) -> Self {
    assert!(!name.contains('\0'), "the name of a fork-join pool cannot contain a NUL byte: {name:?}");
    let pool = Self {
      shared: Arc::new(Shared {
        id: NEXT_POOL.fetch_add(1, Ordering::Relaxed),
        name: name.to_owned(),
        state: Mutex::new(ForkJoinState::new(threads.get())),
        available: Condvar::new(),
        started: AtomicU64::new(0),
      }),
    };
    for slot in 0..threads.get() {
      // A panic here drops `pool`, which shuts down the threads started so far.
      if let Err(error) = Shared::start_thread(&pool.shared, slot) {
        panic!("failed to start a thread of {name}: {error}");
      }
    }
    pool
  }
}

impl DispatcherExecutor for ForkJoinExecutor {
  fn execute(&self, task: Task) -> Result<(), RejectedExecution> {
    let origin = self.shared.current_slot();
    let mut state = self.shared.lock();
    if state.is_shutdown() {
      return Err(RejectedExecution::new(task));
    }
    let wakes = state.enqueue(origin, task);
    drop(state);
    if wakes {
      self.shared.available.notify_one();
    }
    Ok(())
  }

  /// Mirrors `PekkoForkJoinPool.atFullThrottle`
  /// (`ForkJoinExecutorConfigurator.scala:72`). A worker that was woken and has
  /// not claimed its task yet is active.
  fn is_at_full_throttle(&self) -> bool {
    self.shared.lock().is_at_full_throttle()
  }

  fn shutdown(&self) {
    self.shared.lock().shut_down();
    self.shared.available.notify_all();
  }
}

impl Drop for ForkJoinExecutor {
  fn drop(&mut self) {
    self.shutdown();
  }
}

impl Shared {
  fn lock(&self) -> MutexGuard<'_, ForkJoinState> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  /// The slot of the current thread, when it works for this pool. A thread
  /// that ends has no slot any more once its locals are gone.
  fn current_slot(&self) -> Option<usize> {
    let worker = WORKER.try_with(Cell::get).ok().flatten();
    worker.filter(|(pool, _)| *pool == self.id).map(|(_, slot)| slot)
  }

  fn start_thread(shared: &Arc<Self>, slot: usize) -> io::Result<()> {
    let number = shared.started.fetch_add(1, Ordering::Relaxed) + 1;
    let worker = Arc::clone(shared);
    let work = move || {
      WORKER.set(Some((worker.id, slot)));
      let first = worker.take(slot);
      run_tasks(first, || worker.take(slot), || worker.needs_a_worker() && Self::start_thread(&worker, slot).is_ok());
    };
    thread::Builder::new().name(format!("{}-{number}", shared.name)).spawn(work).map(drop)
  }

  /// Whether a worker is still needed. The lock is free again when this
  /// returns, so that starting a thread holds up no other worker. A shutdown may
  /// come in between: the new thread then runs what still waits, and ends.
  fn needs_a_worker(&self) -> bool {
    self.lock().needs_workers()
  }

  /// Waits for the next task of the worker `slot`. Returns `None` once the
  /// pool is shut down and no task is left.
  fn take(&self, slot: usize) -> Option<Task> {
    let mut state = self.lock();
    state.arrive(slot);
    loop {
      if let Some(task) = state.claim(slot) {
        return Some(task);
      }
      if state.is_shutdown() {
        state.leave(slot);
        return None;
      }
      state.fall_asleep(slot);
      let asleep = self.available.wait_while(state, |state| state.keeps_sleeping());
      state = asleep.unwrap_or_else(|poisoned| poisoned.into_inner());
      state.wake_up();
    }
  }
}
