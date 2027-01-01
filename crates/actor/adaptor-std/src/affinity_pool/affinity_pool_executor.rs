// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A thread pool that pins tasks by affinity to per-worker bounded queues.

use std::{
  io,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, AtomicU8, Ordering},
    Arc, Condvar, Mutex, MutexGuard, PoisonError,
  },
  thread::{self, Thread},
  time::{Duration, Instant},
};

use fraktor_actor_port::{thread::ThreadNumbers, DispatcherExecutor, ExecutionFailure, Runnable};

use super::{
  affinity_pool_config::AffinityPoolConfig, fair_distribution_hash_cache::FairDistributionHashCache,
  idle_strategy::IdleStrategy, pool_state::PoolState, queue_selector::QueueSelector,
  rejection_handler::RejectionHandler, throw_on_overflow_rejection_handler::ThrowOnOverflowRejectionHandler,
  worker_queue::WorkerQueue,
};
use crate::thread_numbers::OwnThreadNumbers;
use crate::thread_pool::{discard, report_uncaught};

#[cfg(test)]
#[path = "affinity_pool_executor_test.rs"]
mod tests;

/// A [`DispatcherExecutor`] with `parallelism` dedicated worker threads, each
/// owning a bounded MPSC queue, routing tasks deterministically by affinity.
///
/// Mirrors Apache Pekko v2.0.0's `org.apache.pekko.dispatch.affinity.AffinityPool`
/// (`AffinityPool.scala:112-308`, `reference.conf:402-472`):
///
/// - Eagerly starts `parallelism` worker threads named `<name>-<n>`, numbered as those of a
///   [`ThreadPoolExecutor`](crate::thread_pool::ThreadPoolExecutor) are.
/// - Routes each submitted task via a [`QueueSelector`] (defaulting to
///   [`FairDistributionHashCache`]) into the selected worker's bounded queue of capacity
///   `task-queue-size`.
/// - Rejects tasks with [`RejectedExecution`](fraktor_actor_port::RejectedExecution) when the pool
///   is shutting down or the target worker's queue is full (`ThrowOnOverflowRejectionHandler`,
///   `AffinityPool.scala:416-420`).
/// - On [`shutdown`](DispatcherExecutor::shutdown), stops accepting new tasks, drains already
///   queued tasks, and terminates all workers.
/// - On [`shutdown_now`](Self::shutdown_now), stops workers without draining queued tasks.
/// - When a task panics, replaces the worker on the same queue before dropping the panic payload
///   (`AffinityPool.scala:188-202`).
pub struct AffinityPoolExecutor {
  shared: Arc<Shared>,
}

struct WorkerSlot {
  queue: WorkerQueue,
  idling: AtomicBool,
  interrupted: AtomicBool,
  thread: Mutex<Option<Thread>>,
}

struct Bookkeeping {
  live_workers: usize,
}

struct Shared {
  name: String,
  parallelism: usize,
  idle_cpu_level: u8,
  pool_state: AtomicU8,
  numbers: Arc<dyn ThreadNumbers>,
  slots: Vec<WorkerSlot>,
  queue_selector: Arc<dyn QueueSelector>,
  rejection_handler: Arc<dyn RejectionHandler>,
  bookkeeping: Mutex<Bookkeeping>,
  termination_cv: Condvar,
}

impl AffinityPoolExecutor {
  /// Creates and starts an affinity pool with `config` and a default
  /// [`FairDistributionHashCache`] queue selector (`AffinityPool.scala:364`).
  ///
  /// # Panics
  ///
  /// Panics if `name` contains a NUL byte or if initial worker threads cannot
  /// be spawned.
  pub fn new(name: &str, config: AffinityPoolConfig) -> Self {
    let selector = Arc::new(FairDistributionHashCache::new(config.fair_work_distribution_threshold()));
    Self::with_queue_selector(name, config, selector)
  }

  /// Creates and starts an affinity pool with a custom [`QueueSelector`] and
  /// default [`ThrowOnOverflowRejectionHandler`].
  ///
  /// # Panics
  ///
  /// Panics if `name` contains a NUL byte or if initial worker threads cannot
  /// be spawned.
  pub fn with_queue_selector(name: &str, config: AffinityPoolConfig, queue_selector: Arc<dyn QueueSelector>) -> Self {
    Self::with_handlers(name, config, queue_selector, Arc::new(ThrowOnOverflowRejectionHandler::new()))
  }

  /// Creates and starts an affinity pool with custom [`QueueSelector`] and
  /// [`RejectionHandler`] (`AffinityPool.scala:116-124`).
  ///
  /// # Panics
  ///
  /// Panics if `name` contains a NUL byte or if initial worker threads cannot
  /// be spawned.
  pub fn with_handlers(
    name: &str,
    config: AffinityPoolConfig,
    queue_selector: Arc<dyn QueueSelector>,
    rejection_handler: Arc<dyn RejectionHandler>,
  ) -> Self {
    Self::numbered(name, config, queue_selector, rejection_handler, OwnThreadNumbers::shared())
  }

  /// As [`with_handlers`](Self::with_handlers), with threads that take their
  /// numbers from `numbers`.
  pub(crate) fn numbered(
    name: &str,
    config: AffinityPoolConfig,
    queue_selector: Arc<dyn QueueSelector>,
    rejection_handler: Arc<dyn RejectionHandler>,
    numbers: Arc<dyn ThreadNumbers>,
  ) -> Self {
    assert!(!name.contains('\0'), "the name of an affinity pool cannot contain a NUL byte: {name:?}");
    let parallelism = config.parallelism().get();
    let capacity = config.task_queue_size().get();
    let mut slots = Vec::with_capacity(parallelism);
    for _ in 0..parallelism {
      slots.push(WorkerSlot {
        queue: WorkerQueue::new(capacity),
        idling: AtomicBool::new(false),
        interrupted: AtomicBool::new(false),
        thread: Mutex::new(None),
      });
    }
    let shared = Arc::new(Shared {
      name: name.to_owned(),
      parallelism,
      idle_cpu_level: config.idle_cpu_level(),
      pool_state: AtomicU8::new(PoolState::Uninitialized as u8),
      numbers,
      slots,
      queue_selector,
      rejection_handler,
      bookkeeping: Mutex::new(Bookkeeping { live_workers: 0 }),
      termination_cv: Condvar::new(),
    });
    Shared::start(&shared);
    Self { shared }
  }

  /// Stops accepting new tasks and interrupts all workers without draining
  /// queued tasks (`AffinityPool.scala:231-242`).
  pub fn shutdown_now(&self) {
    let mut bookkeeping = self.shared.lock_bookkeeping();
    if self.shared.state() == PoolState::Terminated {
      return;
    }
    self.shared.set_state(PoolState::ShutDown);
    for slot in &self.shared.slots {
      slot.interrupted.store(true, Ordering::Release);
      slot.unpark();
    }
    self.shared.attempt_termination(&mut bookkeeping);
  }

  /// Returns whether the pool has reached `ShutDown` or `Terminated`
  /// (`AffinityPool.scala:259`).
  #[must_use]
  pub fn is_shutdown(&self) -> bool {
    self.shared.state().is_shutdown()
  }

  /// Returns whether all worker threads have exited (`AffinityPool.scala:257`).
  #[must_use]
  pub fn is_terminated(&self) -> bool {
    self.shared.state().is_terminated()
  }

  /// Blocks until all worker threads terminate or `timeout` elapses
  /// (`AffinityPool.scala:210-224`).
  #[must_use]
  pub fn await_termination(&self, timeout: Duration) -> bool {
    let deadline = Instant::now().checked_add(timeout);
    let mut bookkeeping = self.shared.lock_bookkeeping();
    while !self.shared.state().is_terminated() {
      let Some(deadline) = deadline else {
        bookkeeping = self.shared.termination_cv.wait(bookkeeping).unwrap_or_else(PoisonError::into_inner);
        continue;
      };
      let now = Instant::now();
      if now >= deadline {
        return false;
      }
      let remaining = deadline.saturating_duration_since(now);
      let (guard, _) =
        self.shared.termination_cv.wait_timeout(bookkeeping, remaining).unwrap_or_else(PoisonError::into_inner);
      bookkeeping = guard;
    }
    true
  }
}

impl DispatcherExecutor for AffinityPoolExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let index = self.shared.queue_selector.select_queue(&task, self.shared.parallelism) % self.shared.parallelism;
    let slot = &self.shared.slots[index];
    if !self.shared.state().accepts_tasks() {
      return self.shared.rejection_handler.reject(task).map_err(ExecutionFailure::from);
    }
    match slot.queue.try_push_while_accepting(task, &self.shared.pool_state) {
      | Ok(()) => {
        if slot.idling.load(Ordering::Acquire) {
          slot.unpark();
        }
        Ok(())
      },
      | Err(rejected) => self.shared.rejection_handler.reject(rejected).map_err(ExecutionFailure::from),
    }
  }

  /// Pekko's `AffinityPool` does not implement `LoadMetrics`
  /// (`AffinityPool.scala:124`), so it never reports full throttle.
  fn is_at_full_throttle(&self) -> bool {
    false
  }

  fn shutdown(&self) {
    let mut bookkeeping = self.shared.lock_bookkeeping();
    if self.shared.state().accepts_tasks() {
      self.shared.set_state(PoolState::ShuttingDown);
    }
    for slot in &self.shared.slots {
      slot.unpark();
    }
    self.shared.attempt_termination(&mut bookkeeping);
  }
}

impl Drop for AffinityPoolExecutor {
  fn drop(&mut self) {
    self.shutdown();
  }
}

impl WorkerSlot {
  fn register_thread(&self, handle: Thread) {
    *self.thread.lock().unwrap_or_else(PoisonError::into_inner) = Some(handle);
  }

  fn unpark(&self) {
    if let Some(handle) = self.thread.lock().unwrap_or_else(PoisonError::into_inner).as_ref() {
      handle.unpark();
    }
  }
}

impl Shared {
  fn state(&self) -> PoolState {
    PoolState::from_u8(self.pool_state.load(Ordering::Acquire))
  }

  fn set_state(&self, next: PoolState) {
    self.pool_state.store(next as u8, Ordering::Release);
  }

  fn lock_bookkeeping(&self) -> MutexGuard<'_, Bookkeeping> {
    self.bookkeeping.lock().unwrap_or_else(PoisonError::into_inner)
  }

  fn start(shared: &Arc<Self>) {
    let mut bookkeeping = shared.lock_bookkeeping();
    if shared.state() == PoolState::Uninitialized {
      shared.set_state(PoolState::Initializing);
      for slot_index in 0..shared.parallelism {
        if let Err(error) = Self::spawn_worker(shared, slot_index, &mut bookkeeping) {
          shared.set_state(PoolState::ShutDown);
          for started in &shared.slots[..slot_index] {
            started.interrupted.store(true, Ordering::Release);
            started.unpark();
          }
          panic!("failed to allocate worker thread for affinity pool {}: {error}", shared.name);
        }
      }
      shared.set_state(PoolState::Running);
    }
  }

  fn spawn_worker(shared: &Arc<Self>, slot_index: usize, bookkeeping: &mut Bookkeeping) -> io::Result<()> {
    let number = shared.numbers.next_number();
    let pool = Arc::clone(shared);
    let slot = &shared.slots[slot_index];
    slot.interrupted.store(false, Ordering::Release);
    slot.idling.store(false, Ordering::Release);
    let work = move || Self::worker_run(pool, slot_index);
    let handle = thread::Builder::new().name(format!("{}-{number}", shared.name)).spawn(work)?;
    shared.slots[slot_index].register_thread(handle.thread().clone());
    bookkeeping.live_workers += 1;
    Ok(())
  }

  fn worker_run(shared: Arc<Self>, slot_index: usize) {
    let slot = &shared.slots[slot_index];
    slot.register_thread(thread::current());
    let mut idle_strategy = IdleStrategy::new(shared.idle_cpu_level);

    while !slot.interrupted.load(Ordering::Acquire) {
      let state = shared.state();
      match state {
        | PoolState::Uninitialized | PoolState::ShutDown | PoolState::Terminated => break,
        | PoolState::Initializing | PoolState::Running | PoolState::ShuttingDown => {
          let Some(task) = slot.queue.poll() else {
            if state == PoolState::ShuttingDown {
              break;
            }
            idle_strategy.idle(&slot.idling);
            continue;
          };
          idle_strategy.reset(&slot.idling);
          if Self::execute_and_handle_panic(&shared, slot_index, task) {
            return;
          }
        },
      }
    }

    Self::on_worker_exit(&shared, slot_index);
  }

  /// Runs one task on `slot_index`. Returns `true` if the worker panicked and
  /// should exit (either because a replacement took over during `Running`, or
  /// because the pool is no longer `Running` and must not spawn replacements,
  /// matching `AffinityPool.scala:192`). The system logs the panic behind that, as the exception leaves
  /// the `finally` of the worker for the handler of its thread (`AffinityPool.scala:266-308`).
  fn execute_and_handle_panic(shared: &Arc<Self>, slot_index: usize, task: Runnable) -> bool {
    let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| task.run())) else {
      return false;
    };
    let should_exit = Self::handle_worker_panic(shared, slot_index);
    report_uncaught(&*shared.numbers, payload).into_iter().for_each(discard);
    should_exit
  }

  /// Handles a panicked worker on `slot_index` (`AffinityPool.scala:188-202`).
  /// Spawns a replacement ONLY when `poolState == Running`. If spawning fails
  /// during `Running`, reports the error to the panic hook and returns `false`
  /// so the current thread retains ownership of `slot_index` and keeps draining.
  /// During `ShuttingDown` or later, does not spawn a replacement, detaches and
  /// drops any remaining queued tasks for `slot_index` outside locks, and does
  /// not transition `ShuttingDown` to `ShutDown`/`Terminated`
  /// (`!abruptTermination` guard at `AffinityPool.scala:194`); `shutdown_now`
  /// terminates the pool.
  fn handle_worker_panic(shared: &Arc<Self>, slot_index: usize) -> bool {
    let mut bookkeeping = shared.lock_bookkeeping();
    let state = shared.state();
    if state != PoolState::Running {
      drop(bookkeeping);
      Self::drop_queued_tasks(&shared.slots[slot_index]);
      let mut bookkeeping = shared.lock_bookkeeping();
      bookkeeping.live_workers = bookkeeping.live_workers.saturating_sub(1);
      shared.attempt_termination(&mut bookkeeping);
      return true;
    }
    match Self::spawn_worker(shared, slot_index, &mut bookkeeping) {
      | Ok(()) => {
        bookkeeping.live_workers = bookkeeping.live_workers.saturating_sub(1);
        true
      },
      | Err(error) => {
        drop(bookkeeping);
        drop(panic::catch_unwind(AssertUnwindSafe(|| {
          panic!("failed to replace affinity pool worker {}: {error}", shared.name);
        })));
        false
      },
    }
  }

  fn drop_queued_tasks(slot: &WorkerSlot) {
    for task in slot.queue.drain_all() {
      drop(panic::catch_unwind(AssertUnwindSafe(|| drop(task))));
    }
  }

  fn on_worker_exit(shared: &Arc<Self>, slot_index: usize) {
    if !shared.state().accepts_tasks() {
      Self::drop_queued_tasks(&shared.slots[slot_index]);
    }
    let mut bookkeeping = shared.lock_bookkeeping();
    bookkeeping.live_workers = bookkeeping.live_workers.saturating_sub(1);
    let state = shared.state();
    if bookkeeping.live_workers == 0 && !state.accepts_tasks() {
      if state < PoolState::ShutDown {
        shared.set_state(PoolState::ShutDown);
      }
      shared.attempt_termination(&mut bookkeeping);
    }
  }

  fn attempt_termination(&self, bookkeeping: &mut Bookkeeping) {
    if bookkeeping.live_workers == 0 && self.state() == PoolState::ShutDown {
      self.set_state(PoolState::Terminated);
      self.termination_cv.notify_all();
    }
  }
}
