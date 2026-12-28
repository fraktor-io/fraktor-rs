// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A worker-driven multi-thread dispatcher backed by `ChannelBoundary`'s
//! `ThreadPoolExecutorFactory` (`blocking_io_dispatcher_executor_factory`).
//!
//! Every scheduled task executes on a real pool worker thread (never driven by
//! hand on the test thread via `run_next` or `run_until_idle`). When gated, a
//! worker thread waits for a permit before running `task.run()`, allowing a
//! Quint replay to observe scheduled work and release one worker turn or drain
//! all queued work deterministically.

use std::{
  result,
  sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};

struct PoolState {
  pending: usize,
  permits: usize,
  open: bool,
  completed: usize,
  /// The runs that stand still in `hold_run`.
  held: usize,
  /// How often held runs have been released.
  releases: usize,
  /// Whether `hold_run` returns at once.
  holds_ended: bool,
}

struct PoolInner {
  state: Mutex<PoolState>,
  changed: Condvar,
}

impl PoolInner {
  fn lock(&self) -> MutexGuard<'_, PoolState> {
    self.state.lock().unwrap_or_else(PoisonError::into_inner)
  }
}

/// Owns one `pending` increment for a submitted `Runnable`.
///
/// Pairing the increment 1:1 with this RAII guard ensures `pending` is
/// decremented exactly once regardless of whether the wrapped runnable runs on
/// a pool worker, is dropped on shutdown, or is refused by the underlying pool.
struct PendingGuard {
  inner: Arc<PoolInner>,
  ran: bool,
}

impl Drop for PendingGuard {
  fn drop(&mut self) {
    let mut state = self.inner.lock();
    state.pending -= 1;
    if self.ran {
      state.completed += 1;
    }
    self.inner.changed.notify_all();
  }
}

/// A `DispatcherExecutorFactory` wrapping a real `ThreadPoolExecutorFactory`
/// with optional per-turn gating on the worker threads.
#[derive(Clone)]
pub(crate) struct WorkerPool {
  inner: Arc<PoolInner>,
  factory: Arc<dyn DispatcherExecutorFactory>,
}

impl WorkerPool {
  /// Returns `ChannelBoundary`'s `ThreadPoolExecutorFactory`.
  pub(crate) fn thread_pool_factory() -> Arc<dyn DispatcherExecutorFactory> {
    ChannelBoundary::new()
      .blocking_io_dispatcher_executor_factory()
      .expect("ChannelBoundary provides ThreadPoolExecutorFactory")
  }

  /// Creates a pool whose worker threads wait for permits before running tasks.
  pub(crate) fn new_gated(factory: Arc<dyn DispatcherExecutorFactory>) -> Self {
    Self::with_open(factory, false)
  }

  /// Creates a pool whose worker threads run submitted tasks immediately.
  pub(crate) fn new_open(factory: Arc<dyn DispatcherExecutorFactory>) -> Self {
    Self::with_open(factory, true)
  }

  fn with_open(factory: Arc<dyn DispatcherExecutorFactory>, open: bool) -> Self {
    let state = PoolState { pending: 0, permits: 0, open, completed: 0, held: 0, releases: 0, holds_ended: false };
    Self { inner: Arc::new(PoolInner { state: Mutex::new(state), changed: Condvar::new() }), factory }
  }

  /// Returns whether at least one task is queued or running on this pool.
  pub(crate) fn has_pending(&self) -> bool {
    self.inner.lock().pending > 0
  }

  /// Lets all waiting and future worker tasks run without permits.
  pub(crate) fn open(&self) {
    let mut state = self.inner.lock();
    state.open = true;
    self.inner.changed.notify_all();
  }

  /// Gates future worker tasks so each turn requires a permit from `run_one`.
  pub(crate) fn close(&self) {
    let mut state = self.inner.lock();
    state.open = false;
    state.permits = 0;
  }

  /// Releases one queued task on a worker thread and waits until it finishes.
  /// Returns `false` if no task was scheduled or `limit` expires. A turn that no
  /// task has taken by then is withdrawn, so that no later task runs on it.
  pub(crate) fn run_one(&self, limit: Duration) -> bool {
    let mut state = self.inner.lock();
    if state.pending == 0 {
      return false;
    }
    let target = state.completed + 1;
    state.permits += 1;
    self.inner.changed.notify_all();
    let (mut state, _) = self
      .inner
      .changed
      .wait_timeout_while(state, limit, |s| s.completed < target)
      .unwrap_or_else(PoisonError::into_inner);
    let has_run = state.completed >= target;
    if !has_run {
      state.permits = 0;
    }
    has_run
  }

  /// Waits until an open pool has no pending or in-flight tasks.
  pub(crate) fn wait_idle(&self, limit: Duration) -> bool {
    let state = self.inner.lock();
    let (state, _) =
      self.inner.changed.wait_timeout_while(state, limit, |s| s.pending > 0).unwrap_or_else(PoisonError::into_inner);
    state.pending == 0
  }

  /// Stands still in the run that calls this, until `release_held_run` or
  /// `end_holds`. What the actor is sent meanwhile waits in its mailbox.
  pub(crate) fn hold_run(&self) {
    let mut state = self.inner.lock();
    if state.holds_ended {
      return;
    }
    state.held += 1;
    self.inner.changed.notify_all();
    let release = state.releases;
    let released =
      self.inner.changed.wait_while(state, |s| s.releases == release).unwrap_or_else(PoisonError::into_inner);
    drop(released);
  }

  /// Lets every held run go on, and returns whether there was one.
  pub(crate) fn release_held_run(&self) -> bool {
    let mut state = self.inner.lock();
    let had_held = state.held > 0;
    // Counts the runs as running from here on, so that `wait_rest` waits for them.
    state.held = 0;
    state.releases += 1;
    self.inner.changed.notify_all();
    had_held
  }

  /// Lets every held run go on, and holds none from here on.
  pub(crate) fn end_holds(&self) {
    self.inner.lock().holds_ended = true;
    self.release_held_run();
  }

  /// Waits until an open pool has no task left but the held runs.
  pub(crate) fn wait_rest(&self, limit: Duration) -> bool {
    let state = self.inner.lock();
    let (state, _) = self
      .inner
      .changed
      .wait_timeout_while(state, limit, |s| s.pending > s.held)
      .unwrap_or_else(PoisonError::into_inner);
    state.pending == state.held
  }

  /// Temporarily opens the pool so worker threads finish all pending tasks,
  /// then restores its prior gated state.
  pub(crate) fn drain(&self, limit: Duration) -> bool {
    let mut state = self.inner.lock();
    let was_open = state.open;
    state.open = true;
    self.inner.changed.notify_all();
    let (mut state, _) =
      self.inner.changed.wait_timeout_while(state, limit, |s| s.pending > 0).unwrap_or_else(PoisonError::into_inner);
    let drained = state.pending == 0;
    if !was_open {
      state.open = false;
      state.permits = 0;
    }
    drained
  }
}

struct WorkerExecutor {
  inner: Arc<PoolInner>,
  executor: Box<dyn DispatcherExecutor>,
}

impl DispatcherExecutor for WorkerExecutor {
  /// Hands `task` to the underlying pool behind the gate.
  ///
  /// The task stays in a slot that the gate empties when it runs it. If the pool
  /// refuses the gate, the task itself goes back to the dispatcher, which tries
  /// once more with it (`Dispatcher.scala:153-166`) and gives it one gate again.
  /// A pool that keeps the gate keeps the task with it.
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    {
      let mut state = self.inner.lock();
      state.pending += 1;
      self.inner.changed.notify_all();
    }
    let mut guard = PendingGuard { inner: Arc::clone(&self.inner), ran: false };
    let slot = Arc::new(Mutex::new(Some(task)));
    let gated = Arc::clone(&slot);
    let wrapped = Runnable::new(move || {
      {
        let mut state = guard.inner.lock();
        while !state.open && state.permits == 0 {
          state = guard.inner.changed.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
        if !state.open {
          state.permits -= 1;
        }
      }
      let task = gated.lock().unwrap_or_else(PoisonError::into_inner).take();
      if let Some(task) = task {
        guard.ran = true;
        task.run();
      }
      drop(guard);
    });
    self.executor.execute(wrapped).map_err(|failure| {
      let refused = match failure {
        | ExecutionFailure::Rejected(refused) => refused,
        | ExecutionFailure::NoThread(kept) => return kept.into(),
      };
      let cause = refused.cause().map(ToString::to_string);
      let gate = refused.into_task();
      let task = slot.lock().unwrap_or_else(PoisonError::into_inner).take();
      let Some(task) = task else {
        return RejectedExecution::new(gate).into();
      };
      drop(gate);
      let refused = RejectedExecution::new(task);
      match cause {
        | Some(cause) => refused.with_cause(cause.into()),
        | None => refused,
      }
      .into()
    })
  }

  fn shutdown(&self) {
    {
      let mut state = self.inner.lock();
      state.open = true;
      self.inner.changed.notify_all();
    }
    self.executor.shutdown();
  }
}

impl DispatcherExecutorFactory for WorkerPool {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(WorkerExecutor { inner: Arc::clone(&self.inner), executor: self.factory.create(name) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(WorkerExecutor { inner: Arc::clone(&self.inner), executor: self.factory.create_pinned(name) })
  }
}
