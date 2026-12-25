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

use fraktor_actor_kernel_domain::executor::PoolTicketPhase;
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::Runnable;

use super::actor_cell::ActorCell;
use super::dispatcher_task_executor::DispatcherTaskExecutor;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::dispatch::mailbox::ReservationTracker;
use crate::kernel::dispatch::pool::DispatcherPool;
use crate::kernel::execution_context::PendingWork;
use crate::kernel::execution_host::{catch_unwind, context_id, settle_unwind};
use crate::kernel::executor::{Executor, ShardBoundary};
use crate::kernel::sync::{Arc, LockCell, Weak};

/// Sentinel context ID meaning no context can be identified, matching
/// `GatedExecutor::NO_HOLDER`.
const NO_CONTEXT: usize = usize::MAX;

/// What a [ticket](PoolTicket) does on the thread that takes it, and so on which
/// dispatcher it runs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TicketWork {
  /// The queued tasks, on the internal dispatcher. Its threads leave the
  /// termination callbacks to the default one.
  Tasks,
  /// The end of the system, on the default dispatcher.
  End,
  /// Both, on the default dispatcher, which is the internal one as well.
  All,
}

/// One ticket for a dispatcher of the pool. The thread that runs it does its
/// [work](TicketWork).
///
/// The pool may also refuse the ticket, drop it, or run it on the thread that
/// offers it. Its phase among [`InternalTaskState::tickets`] says whose work it
/// then does.
struct PoolTicket {
  executor: Weak<InternalTaskExecutor>,
  id: u64,
  work: TicketWork,
  /// The context that offers the ticket.
  offerer: Option<usize>,
  /// Whether the ticket has run, so that its drop is no loss.
  ran: bool,
}

impl PoolTicket {
  fn run(mut self) {
    let Some(executor) = self.executor.upgrade() else {
      return;
    };
    self.ran = true;
    let manual = executor.manual.upgrade();
    let by_offerer = self.offerer.is_none() || executor.effective_context() == self.offerer;
    let while_handing = manual
      .as_ref()
      .and_then(|manual| manual.pool())
      .is_some_and(DispatcherPool::is_default_handing_on_current_context);
    // The default executor may run the ticket on the thread that offers it,
    // either directly or inside a nested `ExecutionContextExecutor` handing
    // loop, e.g. `InlineTaskExecutor` via `BootstrapSetup`. The work then waits
    // for the caller's drive instead of running on the waking thread (#1229).
    let leaves = executor.state.with(|state| state.start_ticket(self.id, by_offerer, while_handing));
    if leaves {
      if let Some(manual) = manual {
        manual.notify();
      }
      return;
    }
    drop(manual);
    match self.work {
      | TicketWork::Tasks | TicketWork::All => executor.drain_and_settle(),
      | TicketWork::End => {
        if let Some(system) = executor.system.upgrade() {
          Executor::settle_on_pool(&system);
        }
      },
    }
  }
}

impl Drop for PoolTicket {
  fn drop(&mut self) {
    if self.ran {
      return;
    }
    if let Some(executor) = self.executor.upgrade() {
      executor.state.with(|state| state.leave_ticket(self.id));
    }
  }
}

struct InternalTaskState {
  tasks: VecDeque<Box<dyn FnOnce() + Send>>,
  in_flight: Vec<Option<usize>>,
  deferred_completions: Vec<Option<usize>>,
  completed_epoch: u64,
  /// The work that waits for this system, until the system lets it go with its value.
  waiting: Option<Vec<Box<dyn PendingWork>>>,
  /// The tickets of the pool of which something may still come, each with its
  /// number and its work.
  tickets: Vec<(u64, TicketWork, PoolTicketPhase)>,
  /// The number of the last ticket.
  last_ticket: u64,
  /// Whether a ticket on which a call relied has gone without a settle, so that
  /// the next drive of a caller looks for the end.
  settle_left: bool,
}

impl InternalTaskState {
  fn new() -> Self {
    Self {
      tasks: VecDeque::new(),
      in_flight: Vec::new(),
      deferred_completions: Vec::new(),
      completed_epoch: 0,
      waiting: Some(Vec::new()),
      tickets: Vec::new(),
      last_ticket: 0,
      settle_left: false,
    }
  }

  /// Returns whether a caller's drive finds something to do here.
  fn has_pending(&self) -> bool {
    self.settle_left || !self.tasks.is_empty()
  }

  /// Returns whether a ticket is sure to settle the system after this section,
  /// on the dispatcher where the end of the system runs.
  fn has_waiting_ticket(&self) -> bool {
    self.tickets.iter().any(|(_, work, phase)| *work != TicketWork::Tasks && phase.carries_settle())
  }

  fn offer_ticket(&mut self, work: TicketWork) -> u64 {
    self.last_ticket = self.last_ticket.wrapping_add(1);
    self.tickets.push((self.last_ticket, work, PoolTicketPhase::Offered));
    self.last_ticket
  }

  /// Records the answer of the pool to the ticket `id`, and returns whether the
  /// ticket does the work of the call that offered it.
  fn answer_ticket(&mut self, id: u64, accepted: bool) -> bool {
    let before = self.move_ticket(id, |phase| phase.answered(accepted));
    before.serves_offerer(accepted)
  }

  /// Starts the ticket `id`, and returns whether it leaves its work to the
  /// caller's drive.
  fn start_ticket(&mut self, id: u64, by_offerer: bool, while_handing: bool) -> bool {
    let leaves = self.phase_of(id).leaves_to_caller(by_offerer, while_handing);
    if leaves {
      self.leave_ticket(id);
    } else {
      self.move_ticket(id, PoolTicketPhase::started);
    }
    leaves
  }

  /// Records that the ticket `id` has gone without a settle.
  fn leave_ticket(&mut self, id: u64) {
    let before = self.move_ticket(id, PoolTicketPhase::left);
    self.settle_left |= before.carries_settle();
  }

  fn phase_of(&self, id: u64) -> PoolTicketPhase {
    self.tickets.iter().find(|(number, ..)| *number == id).map_or(PoolTicketPhase::Over, |(.., phase)| *phase)
  }

  /// Takes the ticket `id` a step on, forgets it once it is over, and returns
  /// the phase it had before.
  fn move_ticket(&mut self, id: u64, step: impl FnOnce(PoolTicketPhase) -> PoolTicketPhase) -> PoolTicketPhase {
    let Some(place) = self.tickets.iter().position(|(number, ..)| *number == id) else {
      return PoolTicketPhase::Over;
    };
    let before = self.tickets[place].2;
    match step(before) {
      | PoolTicketPhase::Over => drop(self.tickets.swap_remove(place)),
      | after => self.tickets[place].2 = after,
    }
    before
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
  /// Whether a task waits in the queue, or a lost ticket has left a settle.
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
/// shared list and handed a ticket on the system's internal dispatcher pool
/// (`pekko.actor.internal-dispatcher`, falling back to the default dispatcher
/// only when no separate internal executor exists) when a pool is installed, or
/// drained on the next manual drive outside the system's permit otherwise.
///
/// Plays the part of `system.dispatchers.internalDispatcher` for
/// [`CoordinatedShutdown`](crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdown)
/// (`CoordinatedShutdown.scala:715-717,741-766`, `reference.conf:638-651`).
///
/// The end of the system itself moves on where the guardians run, on the default
/// dispatcher ([`move_end_on`](Self::move_end_on)). Pekko runs the termination
/// callbacks there too (`ActorSystem.scala:1031,1335-1363`).
pub(crate) struct InternalTaskExecutor {
  this: Weak<Self>,
  state: LockCell<InternalTaskState>,
  /// The system whose end a pool thread moves on once it has drained the
  /// queue.
  system: Weak<Executor>,
  boundary: Arc<dyn ShardBoundary>,
  manual: Weak<ManualExecutor<ActorCell>>,
  failures: Weak<DispatcherTaskExecutor>,
  /// Where the callers sleep that wait for the end of the system.
  reservations: Arc<ReservationTracker>,
}

impl InternalTaskExecutor {
  /// Creates the internal executor of `system`, backed by `manual`,
  /// identifying contexts via `boundary` when `ExecutionHost::context_id()` is
  /// `None`, and reporting failures through `failures`. It wakes the callers
  /// that sleep at `reservations` for each task that comes or ends.
  pub(crate) fn new(
    system: Weak<Executor>,
    boundary: Arc<dyn ShardBoundary>,
    manual: Weak<ManualExecutor<ActorCell>>,
    failures: Weak<DispatcherTaskExecutor>,
    reservations: Arc<ReservationTracker>,
    locks: &dyn LockFactory,
  ) -> Arc<Self> {
    let state = LockCell::new(locks.new_lock(), "InternalTaskExecutor::state", InternalTaskState::new());
    Arc::new_cyclic(|this| Self { this: this.clone(), state, system, boundary, manual, failures, reservations })
  }

  /// Resolves the current execution context identically to
  /// `GatedExecutor::declared_context`, falling back to
  /// `ShardBoundary::reentry_context_id()` on `no_std` hosts.
  fn effective_context(&self) -> Option<usize> {
    context_id().or_else(|| self.boundary.reentry_context_id()).filter(|context| *context != NO_CONTEXT)
  }

  /// Returns whether a queued task, or a settle that a lost ticket has left,
  /// waits for a caller's drive.
  pub(crate) fn has_pending(&self) -> bool {
    self.state.with(|state| state.has_pending())
  }

  /// Takes the mark of a settle that a lost ticket has left, for a caller that
  /// settles the system next.
  pub(crate) fn take_left_settle(&self) {
    self.state.with(|state| state.settle_left = false);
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
      queued: state.has_pending(),
      in_flight: InternalTaskState::count_other(&state.in_flight, current),
      deferred: InternalTaskState::count_other(&state.deferred_completions, current),
      own_deferred: state.deferred_completions.contains(&current),
      completed_epoch: state.completed_epoch,
    })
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

  /// Runs the queued tasks on a thread that nobody drives the system with. They
  /// hold the system while they run, as the ticket of an actor's run does.
  ///
  /// A task may have requested the end of the system, as the last phase of a
  /// coordinated shutdown does. The thread drives it on from here, as a pool
  /// thread does after each run of an actor (#2317). It does so also when a task
  /// panics, because other calls rely on the ticket (#2889). A thread of an internal
  /// dispatcher leaves the termination callbacks to the default dispatcher.
  fn drain_and_settle(&self) {
    let system = self.system.upgrade();
    let settle = || match &system {
      | Some(system) if self.has_separate_threads() => Executor::settle_off_pool(system),
      | Some(system) => Executor::settle_on_pool(system),
      | None => {},
    };
    settle_unwind(|| self.drain(), settle);
    settle();
  }

  /// Returns whether the queued tasks run on a dispatcher of their own, and not on
  /// the default one.
  fn has_separate_threads(&self) -> bool {
    self.manual.upgrade().is_some_and(|manual| manual.pool().is_some_and(DispatcherPool::has_separate_internal_slot))
  }

  /// Runs `task` as [`execute`](TaskExecutor::execute) does. Where that leaves the task
  /// to a drive, a system whose actors run in a pool runs it with the next tick,
  /// because it may never be driven.
  pub(crate) fn execute_later(&self, task: Box<dyn FnOnce() + Send>) {
    self.execute(task);
    let pooled = self.manual.upgrade().is_some_and(|manual| manual.pool().is_some());
    if let Some(executor) = self.failures.upgrade().filter(|_| pooled && self.has_pending()) {
      let this = self.this.clone();
      DispatcherTaskExecutor::execute_at_next_tick(&executor, move || {
        if let Some(this) = this.upgrade() {
          this.drain_and_settle();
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

  /// Lets a thread of the default dispatcher move the end of the system on. Where
  /// none takes a ticket, an empty task is left for the drive of the caller.
  pub(crate) fn move_end_on(&self) {
    if !self.has_separate_threads() {
      self.execute(Box::new(|| {}));
      return;
    }
    if !self.try_schedule_settle_async() {
      self.queue(Box::new(|| {}));
      if let Some(manual) = self.manual.upgrade() {
        manual.notify();
      }
    }
  }

  /// Queues `task` and offers a ticket for it to the dispatcher of the queued
  /// tasks. Returns `true` only when a pool accepted the ticket for asynchronous
  /// execution on another thread (not inline on the caller).
  pub(crate) fn try_execute_async(&self, task: Box<dyn FnOnce() + Send>) -> bool {
    let Some(manual) = self.manual.upgrade() else {
      drop(task);
      return false;
    };
    self.queue(task);
    let work = if self.has_separate_threads() { TicketWork::Tasks } else { TicketWork::All };
    if self.offer_pool_ticket(&manual, work) {
      return true;
    }
    manual.notify();
    false
  }

  /// Queues `task`, and wakes the callers that wait for the end.
  fn queue(&self, task: Box<dyn FnOnce() + Send>) {
    self.state.with(|state| state.tasks.push_back(task));
    self.reservations.wake();
  }

  /// Returns whether a thread of the default pool settles the system after this
  /// call. A ticket that the pool has accepted and not started serves the call
  /// as well as one of its own, so repeated calls do not fill the queue of the
  /// pool (#2889).
  ///
  /// The caller leaves its work in the tables first. The ticket takes the lock
  /// of the state when it starts, before it looks at the tables, so it finds
  /// what was there when this call saw it waiting. No task is queued, because a
  /// caller that drains the queue until it is empty would go round for as long
  /// as the ticket waits.
  pub(crate) fn try_schedule_settle_async(&self) -> bool {
    let Some(manual) = self.manual.upgrade() else {
      return false;
    };
    let work = if self.has_separate_threads() { TicketWork::End } else { TicketWork::All };
    self.state.with(|state| state.has_waiting_ticket()) || self.offer_pool_ticket(&manual, work)
  }

  /// Offers the dispatcher of `work` one ticket, and returns whether that ticket
  /// does the work of this call.
  fn offer_pool_ticket(&self, manual: &ManualExecutor<ActorCell>, work: TicketWork) -> bool {
    let Some(pool) = manual.pool() else {
      return false;
    };
    let offerer = self.effective_context();
    let id = self.state.with(|state| state.offer_ticket(work));
    let ticket = PoolTicket { executor: self.this.clone(), id, work, offerer, ran: false };
    let task = Runnable::new(move || ticket.run());
    let offer = || match work {
      | TicketWork::Tasks => pool.execute_internal(task),
      | TicketWork::End | TicketWork::All => pool.execute_default(task),
    };
    let accepted = matches!(catch_unwind(offer), Ok(Ok(())));
    self.state.with(|state| state.answer_ticket(id, accepted))
  }
}

impl TaskExecutor for InternalTaskExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    let _dispatched = self.try_execute_async(task);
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

  fn report_task_failure(&self, message: Option<&str>, cause_type: &'static str, cause: Option<Box<dyn Any + Send>>) {
    if let Some(failures) = self.failures.upgrade() {
      failures.report_task_failure(message, cause_type, cause);
    }
  }
}
