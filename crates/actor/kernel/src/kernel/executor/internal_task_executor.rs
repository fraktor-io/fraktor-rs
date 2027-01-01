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
use core::mem;

use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{ExecutionFailure, Runnable};
use portable_atomic::{AtomicBool, Ordering};

use super::actor_cell::ActorCell;
use super::dispatcher_task_executor::DispatcherTaskExecutor;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::dispatch::mailbox::ReservationTracker;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_context::PendingWork;
use crate::kernel::execution_host::{catch_unwind, context_id};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::{Arc, LockCell, Weak};

/// Sentinel context ID meaning no context can be identified, matching
/// `GatedExecutor::NO_HOLDER`.
const NO_CONTEXT: usize = usize::MAX;

/// Clears the inline-execution flag when `pool.execute_internal` returns or
/// unwinds.
struct ExecuteGuard<'a>(&'a AtomicBool);

impl Drop for ExecuteGuard<'_> {
  fn drop(&mut self) {
    self.0.store(false, Ordering::Release);
  }
}

struct InternalTaskState {
  tasks: DropOneByOne<VecDeque<Box<dyn FnOnce() + Send>>>,
  in_flight: Vec<Option<usize>>,
  deferred_completions: Vec<Option<usize>>,
  completed_epoch: u64,
  /// The work that waits for this system, until the system lets it go with its value.
  waiting: Option<Vec<Box<dyn PendingWork>>>,
}

impl InternalTaskState {
  fn new() -> Self {
    Self {
      tasks: DropOneByOne::default(),
      in_flight: Vec::new(),
      deferred_completions: Vec::new(),
      completed_epoch: 0,
      waiting: Some(Vec::new()),
    }
  }

  fn count_other(entries: &[Option<usize>], current: Option<usize>) -> usize {
    let Some(me) = current else {
      return 0;
    };
    entries.iter().filter(|entry| **entry != Some(me)).count()
  }

  fn remove_one(entries: &mut Vec<Option<usize>>, context: Option<usize>) {
    if let Some(pos) = entries.iter().rposition(|entry| *entry == context) {
      entries.swap_remove(pos);
    }
  }
}

/// What a caller that waits for the end of the system finds among the
/// internal tasks.
pub(crate) struct InternalTaskLook {
  /// Whether a task waits in the queue.
  pub(crate) queued: bool,
  /// How many tasks other contexts run right now.
  pub(crate) in_flight: usize,
  /// How many other contexts are in work they do outside the system's tables
  /// ([`InternalTaskExecutor::enter_deferred_completion`]).
  pub(crate) deferred: usize,
  /// Whether the caller itself is in such work.
  pub(crate) own_deferred: bool,
  /// How many of either have ended so far.
  pub(crate) completed_epoch: u64,
}

/// Releases one in-flight internal task entry, advances the completion epoch,
/// and wakes the callers that wait for the end when the popped task returns or
/// unwinds.
struct InFlightGuard<'a> {
  executor: &'a InternalTaskExecutor,
  context: Option<usize>,
}

impl Drop for InFlightGuard<'_> {
  fn drop(&mut self) {
    self.executor.leave(self.context, |state| &mut state.in_flight);
  }
}

/// Releases one entry of work done outside the system's tables, such as the
/// termination callbacks with their `FinishOnDrop`, advances the completion
/// epoch, and wakes the callers that wait for the end when it finishes or
/// unwinds.
pub(crate) struct DeferredCompletionGuard {
  executor: Arc<InternalTaskExecutor>,
  context: Option<usize>,
}

impl Drop for DeferredCompletionGuard {
  fn drop(&mut self) {
    self.executor.leave(self.context, |state| &mut state.deferred_completions);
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
  boundary: Arc<dyn ShardBoundary>,
  manual: Weak<ManualExecutor<ActorCell>>,
  failures: Weak<DispatcherTaskExecutor>,
  /// Where the callers sleep that wait for the end of the system.
  reservations: Arc<ReservationTracker>,
}

impl InternalTaskExecutor {
  /// Creates the internal executor backed by `manual`,
  /// identifying contexts via `boundary` when `ExecutionHost::context_id()` is
  /// `None`, and reporting failures through `failures`. It wakes the callers
  /// that sleep at `reservations` for each task that comes or ends.
  pub(crate) fn new(
    boundary: Arc<dyn ShardBoundary>,
    manual: Weak<ManualExecutor<ActorCell>>,
    failures: Weak<DispatcherTaskExecutor>,
    reservations: Arc<ReservationTracker>,
    locks: &dyn LockFactory,
  ) -> Arc<Self> {
    let state = LockCell::new(locks.new_lock(), "InternalTaskExecutor::state", InternalTaskState::new());
    Arc::new_cyclic(|this| Self { this: this.clone(), state, boundary, manual, failures, reservations })
  }

  /// Resolves the current execution context identically to
  /// `GatedExecutor::declared_context`, falling back to
  /// `ShardBoundary::reentry_context_id()` on `no_std` hosts.
  fn effective_context(&self) -> Option<usize> {
    context_id().or_else(|| self.boundary.reentry_context_id()).filter(|context| *context != NO_CONTEXT)
  }

  /// Returns whether at least one queued task awaits draining.
  pub(crate) fn has_pending(&self) -> bool {
    self.state.with(|state| !state.tasks.is_empty())
  }

  /// Snapshots the monotonic worker-completion epoch before an executor drive.
  pub(crate) fn completion_epoch(&self) -> u64 {
    self.state.with(|state| state.completed_epoch)
  }

  /// Returns what the calling context finds here when it waits for the end.
  /// What it does by itself is not among it.
  pub(crate) fn look(&self) -> InternalTaskLook {
    let current = self.effective_context();
    self.state.with(|state| InternalTaskLook {
      queued: !state.tasks.is_empty(),
      in_flight: InternalTaskState::count_other(&state.in_flight, current),
      deferred: InternalTaskState::count_other(&state.deferred_completions, current),
      own_deferred: state.deferred_completions.contains(&current),
      completed_epoch: state.completed_epoch,
    })
  }

  /// Returns whether the calling context runs one of the tasks right now.
  pub(crate) fn runs_on_caller(&self) -> bool {
    let current = self.effective_context();
    current.is_some() && self.state.with(|state| state.in_flight.contains(&current))
  }

  /// Records that the calling context does work for the system outside its
  /// tables, which nothing else shows, until the guard goes: the termination
  /// callbacks with their `FinishOnDrop`, or the publication of an
  /// unsubscriber's debug event.
  pub(crate) fn enter_deferred_completion(this: &Arc<Self>) -> DeferredCompletionGuard {
    let current = this.effective_context();
    this.state.with(|state| state.deferred_completions.push(current));
    DeferredCompletionGuard { executor: Arc::clone(this), context: current }
  }

  /// Takes one entry of `context` out of `entries`, and wakes the callers that
  /// wait for the end.
  fn leave(&self, context: Option<usize>, entries: fn(&mut InternalTaskState) -> &mut Vec<Option<usize>>) {
    self.state.with(|state| {
      InternalTaskState::remove_one(entries(state), context);
      state.completed_epoch = state.completed_epoch.wrapping_add(1);
    });
    self.reservations.wake();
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
      let _in_flight = InFlightGuard { executor: self, context: current };
      task();
    }
  }

  /// Runs `task` as [`execute`](TaskExecutor::execute) does. Where that leaves the task
  /// to a drive, a system whose actors run in a pool runs it with the next tick,
  /// because it may never be driven.
  pub(crate) fn execute_later(&self, task: Box<dyn FnOnce() + Send>) {
    self.try_execute_async(task);
    let pooled = self.manual.upgrade().is_some_and(|manual| manual.pool().is_some());
    if let Some(executor) = self.failures.upgrade().filter(|_| pooled && self.has_pending()) {
      let this = self.this.clone();
      DispatcherTaskExecutor::execute_at_next_tick(&executor, move || {
        if let Some(this) = this.upgrade() {
          this.drain();
        }
      });
    }
  }

  /// Drops queued tasks that have not started yet, outside the queue lock.
  pub(crate) fn clear_pending(&self) {
    let pending = self.state.with(|state| mem::take(&mut state.tasks));
    drop(pending);
  }

  /// Keeps `work`, which waits for this system, until the system
  /// [lets it go](Self::release_waiting). After that the work goes at once.
  pub(crate) fn keep(&self, work: Box<dyn PendingWork>) {
    let late = self.state.with(|state| {
      let Some(waiting) = &mut state.waiting else {
        return Some(work);
      };
      if waiting.len() == waiting.capacity() {
        waiting.retain(|work| !work.is_over());
      }
      waiting.push(work);
      None
    });
    if let Some(work) = late {
      work.release();
    }
  }

  /// Lets go of the work that waits for this system, whose value is dropped.
  pub(crate) fn release_waiting(&self) {
    let waiting = self.state.with(|state| state.waiting.take());
    for work in waiting.into_iter().flatten() {
      work.release();
    }
  }
  /// Queues `task` and tries to dispatch draining asynchronously onto the
  /// internal/default pool. Returns `true` only when a pool accepted the ticket
  /// for asynchronous execution on another thread (not inline on the caller).
  pub(crate) fn try_execute_async(&self, task: Box<dyn FnOnce() + Send>) -> bool {
    let (dispatched, ran_inline) = self.dispatch_probe(Some(task));
    dispatched && !ran_inline
  }

  /// Returns whether the internal/default pool takes tasks and runs them on other
  /// threads. A pool that refuses cannot bring the end of the system about, and one
  /// that runs tasks inline (e.g. an inline `BootstrapSetup` `TaskExecutor`) would do
  /// so on the calling thread.
  pub(crate) fn runs_drop_off_thread(&self) -> bool {
    let Some(manual) = self.manual.upgrade() else {
      return false;
    };
    if manual.pool().is_none() {
      return false;
    }
    let (dispatched, ran_inline) = self.dispatch_probe(None);
    dispatched && !ran_inline
  }

  fn dispatch_probe(&self, task: Option<Box<dyn FnOnce() + Send>>) -> (bool, bool) {
    let Some(manual) = self.manual.upgrade() else {
      drop(task);
      return (false, false);
    };
    if let Some(task) = task {
      self.state.with(|state| state.tasks.push_back(task));
      self.reservations.wake();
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
      let ticket = Runnable::new(move || {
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
        }
      });
      let dispatched = {
        let _guard = ExecuteGuard(&in_execute);
        // The task stays in the queue, so nobody reports why the pool did not take its ticket.
        let handed_over = DropOneByOne(Some(catch_unwind(|| pool.execute_internal(ticket))));
        matches!(*handed_over, Some(Ok(Ok(()))))
      };
      let inline = ran_inline.load(Ordering::Acquire);
      if !dispatched || inline {
        manual.notify();
      }
      return (dispatched, inline);
    }
    manual.notify();
    (false, false)
  }
}

impl TaskExecutor for InternalTaskExecutor {
  /// Queues `task`. A pool that does not take the ticket leaves the task in the queue for
  /// a drive of the system, so this never fails.
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.try_execute_async(task);
    Ok(())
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
    let mut cause = DropOneByOne(cause);
    if let Some(failures) = self.failures.upgrade() {
      failures.report_failure_with_cause(message, cause_type, cause.take());
    }
  }

  fn report_task_failure(&self, message: Option<&str>, cause_type: &'static str, cause: Option<Box<dyn Any + Send>>) {
    let mut cause = DropOneByOne(cause);
    if let Some(failures) = self.failures.upgrade() {
      failures.report_task_failure(message, cause_type, cause.take());
    }
  }
}
