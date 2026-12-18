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

//! The system's internal [`TaskExecutor`] for non-reentrant continuations.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::any::Any;
use core::time::Duration;

use fraktor_actor_kernel_domain::executor::PoolDrainDecision;
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{WakeSignal, WakeSignalFactory};
use portable_atomic::{AtomicBool, Ordering};

use super::actor_cell::ActorCell;
use super::dispatcher_task_executor::DispatcherTaskExecutor;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::execution_host::{catch_unwind, context_id};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};

/// Sentinel context ID meaning no context can be identified, matching
/// `GatedExecutor::NO_HOLDER`.
use core::hint;
use core::mem;
const NO_CONTEXT: usize = usize::MAX;

/// Bounded wait slice when waiting for another pool worker's in-flight work.
const WAIT_SLICE: Duration = Duration::from_secs(1);

/// Clears the inline-execution flag when `pool.execute_default` returns or
/// unwinds.
struct ExecuteGuard<'a>(&'a AtomicBool);

impl Drop for ExecuteGuard<'_> {
  fn drop(&mut self) {
    self.0.store(false, Ordering::Release);
  }
}

struct InternalTaskState {
  tasks: VecDeque<Box<dyn FnOnce() + Send>>,
  in_flight: Vec<Option<usize>>,
  deferred_completions: Vec<Option<usize>>,
  completed_epoch: u64,
  waiters: Vec<Arc<dyn WakeSignal>>,
}

impl InternalTaskState {
  fn new() -> Self {
    Self {
      tasks: VecDeque::new(),
      in_flight: Vec::new(),
      deferred_completions: Vec::new(),
      completed_epoch: 0,
      waiters: Vec::new(),
    }
  }

  fn count_other(entries: &[Option<usize>], current: Option<usize>) -> usize {
    let Some(me) = current else {
      return 0;
    };
    entries.iter().filter(|entry| **entry != Some(me)).count()
  }

  fn decision_for(&self, current: Option<usize>, observed_epoch: u64, end_moves_elsewhere: bool) -> PoolDrainDecision {
    PoolDrainDecision::decide(
      self.tasks.is_empty(),
      Self::count_other(&self.in_flight, current),
      Self::count_other(&self.deferred_completions, current),
      self.completed_epoch != observed_epoch,
      end_moves_elsewhere,
    )
  }

  fn remove_one(entries: &mut Vec<Option<usize>>, context: Option<usize>) {
    if let Some(pos) = entries.iter().rposition(|entry| *entry == context) {
      entries.swap_remove(pos);
    }
  }
}

/// Releases one in-flight internal task entry, advances the completion epoch,
/// and wakes waiting callers when the popped task returns or unwinds.
struct InFlightGuard<'a> {
  state: &'a LockCell<InternalTaskState>,
  context: Option<usize>,
}

impl Drop for InFlightGuard<'_> {
  fn drop(&mut self) {
    let waiters = self.state.with(|state| {
      InternalTaskState::remove_one(&mut state.in_flight, self.context);
      state.completed_epoch = state.completed_epoch.wrapping_add(1);
      mem::take(&mut state.waiters)
    });
    for waiter in waiters {
      waiter.notify();
    }
  }
}

/// Releases one deferred termination completion entry (callbacks +
/// `FinishOnDrop`), advances the completion epoch, and wakes waiting callers
/// when it finishes or unwinds.
pub(crate) struct DeferredCompletionGuard {
  executor: Arc<InternalTaskExecutor>,
  context: Option<usize>,
}

impl Drop for DeferredCompletionGuard {
  fn drop(&mut self) {
    let waiters = self.executor.state.with(|state| {
      InternalTaskState::remove_one(&mut state.deferred_completions, self.context);
      state.completed_epoch = state.completed_epoch.wrapping_add(1);
      mem::take(&mut state.waiters)
    });
    for waiter in waiters {
      waiter.notify();
    }
  }
}

/// Runs internal system continuations off the calling thread: queued in a
/// shared list and handed a ticket on the system's default dispatcher pool
/// when one is installed and open, or drained on the next manual drive
/// outside the system's permit otherwise.
///
/// Plays the part of `system.dispatchers.internalDispatcher` for
/// [`CoordinatedShutdown`](crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdown)
/// (`CoordinatedShutdown.scala:717`), so a waker never polls a shutdown task
/// synchronously on the waking thread or while the system's permit is held.
pub(crate) struct InternalTaskExecutor {
  this: Weak<Self>,
  state: LockCell<InternalTaskState>,
  signals: spin::Once<Arc<dyn WakeSignalFactory>>,
  settle: spin::Once<Box<dyn Fn() + Send + Sync>>,
  boundary: Arc<dyn ShardBoundary>,
  manual: Weak<ManualExecutor<ActorCell>>,
  failures: Weak<DispatcherTaskExecutor>,
}

impl InternalTaskExecutor {
  /// Creates an internal executor backed by `manual`, identifying contexts via
  /// `boundary` when `ExecutionHost::context_id()` is `None`, and reporting
  /// failures through `failures`.
  pub(crate) fn new(
    boundary: Arc<dyn ShardBoundary>,
    manual: Weak<ManualExecutor<ActorCell>>,
    failures: Weak<DispatcherTaskExecutor>,
  ) -> Arc<Self> {
    Arc::new_cyclic(|this| {
      let state = LockCell::new(SpinLockFactory.new_lock(), "InternalTaskExecutor::state", InternalTaskState::new());
      Self {
        this: this.clone(),
        state,
        signals: spin::Once::new(),
        settle: spin::Once::new(),
        boundary,
        manual,
        failures,
      }
    })
  }

  /// Resolves the current execution context identically to
  /// `GatedExecutor::declared_context`, falling back to
  /// `ShardBoundary::reentry_context_id()` on `no_std` hosts.
  fn effective_context(&self) -> Option<usize> {
    context_id().or_else(|| self.boundary.reentry_context_id()).filter(|context| *context != NO_CONTEXT)
  }

  /// Installs the wake signal factory used when waiting for in-flight pool
  /// workers to finish their popped internal tasks or deferred completions.
  pub(crate) fn set_signals(&self, signals: Arc<dyn WakeSignalFactory>) {
    self.signals.call_once(|| signals);
  }

  /// Installs what a pool thread does once it has drained the queue: settle
  /// the system, as it does after each run of an actor (#2317).
  pub(crate) fn set_settle(&self, settle: Box<dyn Fn() + Send + Sync>) {
    self.settle.call_once(|| settle);
  }

  /// Returns whether at least one queued task awaits draining.
  pub(crate) fn has_pending(&self) -> bool {
    self.state.with(|state| !state.tasks.is_empty())
  }

  /// Snapshots the monotonic worker-completion epoch before an executor drive.
  pub(crate) fn completion_epoch(&self) -> u64 {
    self.state.with(|state| state.completed_epoch)
  }

  /// Evaluates [`PoolDrainDecision`] against the current queue, other contexts'
  /// in-flight internal tasks / deferred completions, `observed_epoch`, and
  /// whether another context moves the end of the system on
  /// (`end_moves_elsewhere`).
  pub(crate) fn drain_decision(&self, observed_epoch: u64, end_moves_elsewhere: bool) -> PoolDrainDecision {
    let current = self.effective_context();
    self.state.with(|state| state.decision_for(current, observed_epoch, end_moves_elsewhere))
  }

  /// Waits outside any system permit until another context finishes its
  /// in-flight internal task or deferred completion, or new queued work
  /// arrives.
  pub(crate) fn wait_for_workers(&self, observed_epoch: u64) {
    let current = self.effective_context();
    let Some(signals) = self.signals.get() else {
      if self.drain_decision(observed_epoch, false) == PoolDrainDecision::WaitForWorkers {
        hint::spin_loop();
      }
      return;
    };
    let signal: Arc<dyn WakeSignal> = Arc::from(signals.new_signal());
    let registered = self.state.with(|state| {
      if state.decision_for(current, observed_epoch, false) != PoolDrainDecision::WaitForWorkers {
        return false;
      }
      state.waiters.push(Arc::clone(&signal));
      true
    });
    if registered {
      let _woken = signal.wait(WAIT_SLICE);
    }
  }

  /// Records an in-flight deferred termination completion (callbacks +
  /// `FinishOnDrop`) running outside the system permit on the current context.
  pub(crate) fn enter_deferred_completion(self: &Arc<Self>) -> DeferredCompletionGuard {
    let current = self.effective_context();
    self.state.with(|state| state.deferred_completions.push(current));
    DeferredCompletionGuard { executor: Arc::clone(self), context: current }
  }

  /// Runs every queued task in FIFO order, outside any lock, tracking each
  /// popped task as in-flight until it finishes or unwinds.
  pub(crate) fn drain(&self) {
    let current = self.effective_context();
    loop {
      let task = self.state.with(|state| {
        let task = state.tasks.pop_front()?;
        state.in_flight.push(current);
        Some(task)
      });
      let Some(task) = task else {
        return;
      };
      let _in_flight = InFlightGuard { state: &self.state, context: current };
      task();
    }
  }

  /// Drops queued tasks that have not started yet, outside the queue lock.
  pub(crate) fn clear_pending(&self) {
    let (pending, waiters) = self.state.with(|state| {
      let pending = mem::take(&mut state.tasks);
      let waiters = mem::take(&mut state.waiters);
      (pending, waiters)
    });
    for waiter in waiters {
      waiter.notify();
    }
    drop(pending);
  }
}

impl TaskExecutor for InternalTaskExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    let Some(manual) = self.manual.upgrade() else {
      drop(task);
      return;
    };
    let waiters = self.state.with(|state| {
      state.tasks.push_back(task);
      mem::take(&mut state.waiters)
    });
    for waiter in waiters {
      waiter.notify();
    }
    if let Some(pool) = manual.pool() {
      let submitter = self.effective_context();
      let in_execute = Arc::new(AtomicBool::new(true));
      let ran_inline = Arc::new(AtomicBool::new(false));
      let ticket_in_execute = Arc::clone(&in_execute);
      let ticket_ran_inline = Arc::clone(&ran_inline);
      let ticket_manual = self.manual.clone();
      let ticket_boundary = Arc::clone(&self.boundary);
      let this = self.this.clone();
      let ticket: Box<dyn FnOnce() + Send> = Box::new(move || {
        let manual = ticket_manual.upgrade();
        let ticket_context = context_id().or_else(|| ticket_boundary.reentry_context_id()).filter(|c| *c != NO_CONTEXT);
        let same_call = (ticket_in_execute.load(Ordering::Acquire)
          && (submitter.is_none() || ticket_context == submitter))
          || manual
            .as_ref()
            .and_then(|manual| manual.pool())
            .is_some_and(|pool| pool.is_default_handing_on_current_context());
        if same_call {
          // The default executor ran this ticket synchronously on the
          // submitting thread (either directly or inside a nested
          // `ExecutionContextExecutor` handing loop, e.g. `InlineTaskExecutor`
          // via `BootstrapSetup`). Leave the task queued for manual driving
          // instead of polling inline on the waking thread (#1229).
          ticket_ran_inline.store(true, Ordering::Release);
          if let Some(manual) = manual {
            manual.notify();
          }
          return;
        }
        drop(manual);
        if let Some(executor) = this.upgrade() {
          executor.drain();
          // A task may have requested the end of the system, as the last
          // phase of a coordinated shutdown does; the pool thread drives it
          // on from here, as a pool thread does after each run of an actor
          // (#2317).
          if let Some(settle) = executor.settle.get() {
            settle();
          }
        }
      });
      let dispatched = {
        let _guard = ExecuteGuard(&in_execute);
        matches!(catch_unwind(|| pool.execute_default(ticket)), Ok(Ok(())))
      };
      if dispatched && !ran_inline.load(Ordering::Acquire) {
        return;
      }
    }
    manual.notify();
  }

  fn report_failure(&self, message: Option<&str>) {
    if let Some(failures) = self.failures.upgrade() {
      failures.report_failure(message);
    }
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    if let Some(failures) = self.failures.upgrade() {
      failures.report_failure_with_cause(message, cause_type, cause);
    }
  }
}
