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
  cell::{Cell, RefCell},
  io,
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Condvar, Mutex, MutexGuard, Weak,
  },
  thread,
  time::Duration,
};

use fraktor_actor_port::{DispatcherExecutor, RejectedExecution};

use super::{
  fork_join_config::ForkJoinConfig,
  fork_join_state::ForkJoinState,
  worker_loop::{run_tasks, Task},
};

#[cfg(test)]
#[path = "fork_join_executor_test.rs"]
mod tests;

/// Tells the pools of a process apart, so that a worker of one pool counts as
/// outside another.
static NEXT_POOL: AtomicU64 = AtomicU64::new(0);

struct WorkerContext {
  pool_id: u64,
  slot: usize,
  pool: Weak<Shared>,
  blocking_depth: usize,
}

thread_local! {
  /// The pool this thread works for, its slot, and its managed blocking depth.
  static WORKER: RefCell<Option<WorkerContext>> = const { RefCell::new(None) };
}

/// Makes this thread the worker of a slot until it is dropped, which must
/// happen no later than the thread gives the slot up. A panic payload dropped
/// afterwards would otherwise block or fill the slot of another thread.
struct WorkerRegistration;

impl WorkerRegistration {
  fn enter(pool: &Arc<Shared>, slot: usize) -> Self {
    let context = WorkerContext { pool_id: pool.id, slot, pool: Arc::downgrade(pool), blocking_depth: 0 };
    WORKER.with(|cell| {
      *cell.borrow_mut() = Some(context);
    });
    Self
  }
}

impl Drop for WorkerRegistration {
  fn drop(&mut self) {
    WORKER
      .try_with(|cell| {
        *cell.borrow_mut() = None;
      })
      .unwrap_or(());
  }
}

struct BlockingGuard {
  pool: Option<(Arc<Shared>, usize)>,
}

impl BlockingGuard {
  fn enter() -> Self {
    let entered = WORKER
      .try_with(|cell| {
        let mut guard = cell.borrow_mut();
        let ctx = guard.as_mut()?;
        let first = ctx.blocking_depth == 0;
        ctx.blocking_depth += 1;
        if first {
          ctx.pool.upgrade().map(|pool| (pool, ctx.slot))
        } else {
          None
        }
      })
      .ok()
      .flatten();
    if let Some((ref pool, slot)) = entered {
      pool.enter_blocking(slot);
    }
    Self { pool: entered }
  }
}

impl Drop for BlockingGuard {
  fn drop(&mut self) {
    WORKER
      .try_with(|cell| {
        if let Some(ctx) = cell.borrow_mut().as_mut() {
          ctx.blocking_depth = ctx.blocking_depth.saturating_sub(1);
        }
      })
      .unwrap_or(());
    if let Some((pool, slot)) = self.pool.take() {
      pool.exit_blocking(slot);
    }
  }
}

/// Executes `f` inside a managed blocking section for the current
/// [`ForkJoinExecutor`] worker thread, or directly when called off-pool.
pub(super) fn run_blocking<F, R>(f: F) -> R
where
  F: FnOnce() -> R,
{
  let _guard = BlockingGuard::enter();
  f()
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
        state: Mutex::new(ForkJoinState::with_limits(
          config.parallelism().get(),
          config.max_pool_size().get(),
          config.minimum_runnable(),
          config.task_peeking_mode(),
        )),
        available: Condvar::new(),
        started: AtomicU64::new(0),
      }),
    }
  }
}

impl DispatcherExecutor for ForkJoinExecutor {
  /// The lock stays held while a lazy worker thread starts, matching
  /// [`ThreadPoolExecutor`](super::ThreadPoolExecutor): if the OS refuses the
  /// thread and no worker is live, the submitted task is rejected without
  /// stranding concurrent submissions.
  fn execute(&self, task: Task) -> Result<(), RejectedExecution> {
    let origin = self.shared.current_slot();
    let wakes = self.shared.lock().submit(origin, task, |slot| Shared::start_thread(&self.shared, slot))?;
    if wakes {
      self.shared.available.notify_one();
    }
    Ok(())
  }

  /// Mirrors `PekkoForkJoinPool.atFullThrottle`
  /// (`ForkJoinExecutorConfigurator.scala:72`). A worker that was woken and has
  /// not claimed its task yet is active; one inside
  /// [`blocking`](super::blocking) is not.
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
    WORKER
      .try_with(|cell| cell.borrow().as_ref().filter(|ctx| ctx.pool_id == self.id).map(|ctx| ctx.slot))
      .ok()
      .flatten()
  }

  fn start_thread(shared: &Arc<Self>, slot: usize) -> io::Result<()> {
    let number = shared.started.fetch_add(1, Ordering::Relaxed) + 1;
    let worker = Arc::clone(shared);
    let work = move || {
      let registration = Cell::new(Some(WorkerRegistration::enter(&worker, slot)));
      let take = || {
        let task = worker.take(slot);
        if task.is_none() {
          registration.set(None);
        }
        task
      };
      let replace = || {
        registration.set(None);
        let replaced = worker.replace_after_panic(slot);
        if !replaced {
          registration.set(Some(WorkerRegistration::enter(&worker, slot)));
        }
        replaced
      };
      run_tasks(take(), take, replace);
    };
    thread::Builder::new().name(format!("{}-{number}", shared.name)).spawn(work).map(drop)
  }

  fn enter_blocking(self: &Arc<Self>, slot: usize) {
    let wakes = self.lock().enter_blocking(slot, |new_slot| Self::start_thread(self, new_slot));
    if wakes {
      self.available.notify_one();
    }
  }

  fn exit_blocking(&self, slot: usize) {
    let wakes = self.lock().exit_blocking(slot);
    if wakes {
      self.available.notify_all();
    }
  }

  /// Replaces a panicked worker thread on `slot` if the pool still needs
  /// workers, or retires `slot` immediately when the pool has surplus workers.
  /// Returns `true` when this panicked thread should exit `run_tasks`.
  fn replace_after_panic(self: &Arc<Self>, slot: usize) -> bool {
    let (stop, wakes) = self.lock().replace(slot, |slot| Self::start_thread(self, slot));
    if wakes {
      self.available.notify_one();
    }
    stop
  }

  /// Waits for the next task of the worker `slot`. Returns `None` once the
  /// pool is shut down, has surplus workers above `effective_limit`, or the
  /// worker stays idle past `keep_alive_time` with no task waiting.
  fn take(&self, slot: usize) -> Option<Task> {
    let mut state = self.lock();
    state.arrive(slot);
    loop {
      if state.is_surplus() {
        let wakes = state.retire_surplus(slot);
        drop(state);
        if wakes {
          self.available.notify_one();
        }
        return None;
      }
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
      if state.is_surplus() {
        let wakes = state.retire_surplus(slot);
        drop(state);
        if wakes {
          self.available.notify_one();
        }
        return None;
      }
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
