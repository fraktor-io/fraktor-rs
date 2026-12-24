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

use std::{
  cell::Cell,
  io,
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Condvar, Mutex, MutexGuard,
  },
  thread,
  time::Duration,
};

use fraktor_actor_port::{DispatcherExecutor, RejectedExecution};

use super::{
  fork_join_config::ForkJoinConfig,
  fork_join_state::{EnqueueAction, ForkJoinState},
  worker_loop::{run_tasks, Task},
};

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
/// - A worker claims from its own queue first. While other work waits it does so at most three
///   times in a row, and then claims the oldest task of the other queues, so that neither outside
///   tasks nor the ones a blocked worker submitted starve behind actors that keep telling
///   themselves.
/// - A submission wakes a sleeping worker, also when it comes from a callback that goes on to wait
///   for it. It wakes none when as many woken workers are still on their way as tasks wait.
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
  keep_alive_time: Duration,
  state: Mutex<ForkJoinState>,
  available: Condvar,
  started: AtomicU64,
}

impl ForkJoinExecutor {
  /// Creates a fork-join pool with up to `threads` worker threads, 60-second
  /// idle keep-alive (`ForkJoinPoolConstants.scala:22`), and `FIFO` peeking
  /// (`reference.conf:488-490`). No thread starts until a task is submitted.
  ///
  /// # Panics
  ///
  /// Panics when `name` contains a NUL byte, which a thread's name cannot hold.
  pub fn new(name: &str, threads: NonZeroUsize) -> Self {
    Self::with_config(name, ForkJoinConfig::new(threads))
  }

  /// Creates a fork-join pool configured by `config`. No thread starts until a
  /// task is submitted; idle threads end after `config.keep_alive_time()`.
  ///
  /// # Panics
  ///
  /// Panics when `name` contains a NUL byte, which a thread's name cannot hold.
  pub fn with_config(name: &str, config: ForkJoinConfig) -> Self {
    assert!(!name.contains('\0'), "the name of a fork-join pool cannot contain a NUL byte: {name:?}");
    Self {
      shared: Arc::new(Shared {
        id: NEXT_POOL.fetch_add(1, Ordering::Relaxed),
        name: name.to_owned(),
        keep_alive_time: config.keep_alive_time(),
        state: Mutex::new(ForkJoinState::with_peeking_mode(config.parallelism().get(), config.task_peeking_mode())),
        available: Condvar::new(),
        started: AtomicU64::new(0),
      }),
    }
  }
}

impl DispatcherExecutor for ForkJoinExecutor {
  fn execute(&self, task: Task) -> Result<(), RejectedExecution> {
    let origin = self.shared.current_slot();
    let mut state = self.shared.lock();
    if state.is_shutdown() {
      return Err(RejectedExecution::new(task));
    }
    let action = state.enqueue_or_spawn(origin, task);
    drop(state);
    match action {
      | EnqueueAction::None => {},
      | EnqueueAction::Wake => self.shared.available.notify_one(),
      | EnqueueAction::Spawn(slot) => {
        if let Err(error) = Shared::start_thread(&self.shared, slot) {
          let mut state = self.shared.lock();
          state.spawn_failed(slot);
          if !state.has_live_worker() {
            if let Some(rejected) = state.claim(slot) {
              return Err(RejectedExecution::new(rejected).with_cause(Box::new(error)));
            }
          }
        }
      },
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
      run_tasks(first, || worker.take(slot), || worker.replace_after_panic(slot));
    };
    thread::Builder::new().name(format!("{}-{number}", shared.name)).spawn(work).map(drop)
  }

  /// Replaces a panicked worker thread on `slot` if the pool still needs
  /// workers; otherwise releases `slot` so a later task can spawn again.
  fn replace_after_panic(self: &Arc<Self>, slot: usize) -> bool {
    if self.needs_a_worker() && Self::start_thread(self, slot).is_ok() {
      return true;
    }
    self.lock().leave(slot);
    false
  }

  /// Whether a worker is still needed. The lock is free again when this
  /// returns, so that starting a thread holds up no other worker. A shutdown may
  /// come in between: the new thread then runs what still waits, and ends.
  fn needs_a_worker(&self) -> bool {
    self.lock().needs_workers()
  }

  /// Waits for the next task of the worker `slot`. Returns `None` once the
  /// pool is shut down or the worker stays idle past `keep_alive_time`, and no
  /// task is left in any queue.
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
      let (guard, waited) = self
        .available
        .wait_timeout_while(state, self.keep_alive_time, |state| state.keeps_sleeping())
        .unwrap_or_else(|poisoned| poisoned.into_inner());
      state = guard;
      state.wake_up();
      if let Some(task) = state.claim(slot) {
        return Some(task);
      }
      if state.is_shutdown() || waited.timed_out() {
        state.leave(slot);
        return None;
      }
    }
  }
}
