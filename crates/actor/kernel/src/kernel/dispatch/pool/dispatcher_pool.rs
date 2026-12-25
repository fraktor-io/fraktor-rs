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

//! The executors of the dispatchers of a system whose mailboxes run on pools.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use fraktor_actor_port::{DispatcherExecutor, RejectedExecution, Runnable};

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::execution_context_executor::ExecutionContextExecutor;
use super::{LazyDispatcherExecutor, PoolAttachment};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "dispatcher_pool_test.rs"]
mod tests;

/// The value that names no execution context, under the contract of
/// `ExecutionHost::context_id` and `ShardBoundary::reentry_context_id`.
const NO_CONTEXT: usize = usize::MAX;

/// Removes the calling context from `reporting` once its publication ends,
/// also when the report unwinds.
struct ReportDone<'a> {
  reporting: &'a LockCell<Vec<usize>>,
  context: usize,
}

impl Drop for ReportDone<'_> {
  fn drop(&mut self) {
    self.reporting.with(|reporting| {
      if let Some(at) = reporting.iter().position(|context| *context == self.context) {
        reporting.swap_remove(at);
      }
    });
  }
}

/// The executor of one slot.
enum PoolSlot {
  /// The executor of a pinned actor, made once and kept until its slot
  /// leaves.
  Fixed(Arc<dyn DispatcherExecutor>),
  /// The executor of a dispatcher's thread pool, shut down once it stays
  /// without inhabitants for its `shutdown-timeout` and made again when work
  /// comes back (#1513).
  Lazy(Arc<LazyDispatcherExecutor>),
}

impl PoolSlot {
  fn share(&self) -> Self {
    match self {
      | Self::Fixed(executor) => Self::Fixed(Arc::clone(executor)),
      | Self::Lazy(dispatcher) => Self::Lazy(Arc::clone(dispatcher)),
    }
  }

  /// The executor to hand work to. A lazy one is made when an inhabitant
  /// holds the dispatcher and none exists; with no inhabitant there is none.
  fn executor(&self) -> Option<Arc<dyn DispatcherExecutor>> {
    match self {
      | Self::Fixed(executor) => Some(Arc::clone(executor)),
      | Self::Lazy(dispatcher) => dispatcher.executor(),
    }
  }

  /// Returns whether the slot's executor has no thread to spare
  /// (`LoadMetrics.atFullThrottle`).
  fn is_at_full_throttle(&self) -> bool {
    match self {
      | Self::Fixed(executor) => executor.is_at_full_throttle(),
      | Self::Lazy(dispatcher) => dispatcher.is_at_full_throttle(),
    }
  }

  /// Runs `task` on the slot, trying once more when it is refused
  /// (`Dispatcher.executeTask`).
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    match self {
      | Self::Fixed(executor) => match executor.execute(task) {
        | Ok(()) => Ok(()),
        | Err(refused) => executor.execute(refused.into_task()),
      },
      | Self::Lazy(dispatcher) => dispatcher.execute(task),
    }
  }

  /// Shuts the slot's executor down for good: a pinned actor stopped, or
  /// the system terminates.
  fn shutdown(&self) {
    match self {
      | Self::Fixed(executor) => executor.shutdown(),
      | Self::Lazy(dispatcher) => dispatcher.terminate(),
    }
  }
}

/// The executors of a pool by slot, and the tickets each slot keeps. Both
/// are behind one lock, so that a ticket is kept only while its slot has an
/// executor: a slot that leaves takes its tickets with it in the same step,
/// and a ticket kept after that finds no executor and is not kept (#1565).
struct Slots {
  executors: BTreeMap<usize, PoolSlot>,
  /// The tickets of each slot that found no runnable task. A slot with none
  /// kept has no entry.
  parked: BTreeMap<usize, usize>,
}

/// A piece of work a pool runs: it takes the permit of the system and runs
/// one task of the dispatcher it was handed for.
pub(crate) type Ticket = Runnable;

/// The executors of a system's dispatchers, by slot (#256, stage 5a of #234).
///
/// The system's [`ManualExecutor`](crate::kernel::dispatch::calling_thread::ManualExecutor)
/// makes the tickets and hands them over here, one for each task. A ticket
/// names the run of a mailbox, as Pekko hands the mailbox itself to the
/// executor (`Dispatcher.registerForExecution`, #105), or it runs the first
/// runnable task of its dispatcher in the system's list.
///
/// A slot is never given to a second executor: a pinned actor's executor
/// leaves the table when the actor stops, and the next pinned actor gets a
/// new slot. The table therefore holds the executors that run, however many
/// pinned actors came and went (#1565), and a ticket made for a removed slot
/// can never run the work of another executor.
pub(crate) struct DispatcherPool {
  /// The executors, and the tickets that found no runnable task though the
  /// list held tasks of their slot (a turn of the guardian waiting for the
  /// one that runs). Those are handed over again once the list changes, so
  /// that every task keeps a ticket.
  slots: LockCell<Slots>,
  /// The slot the next added executor gets.
  next_slot: AtomicUsize,
  /// The number of tickets kept, so that a run that ends with none kept does
  /// not take the lock. It changes only under the lock.
  parked_total: AtomicUsize,
  /// Execution contexts currently reporting a refusal, so nested refusals on
  /// the same context are not re-published while independent contexts report
  /// concurrently (C6).
  reporting: LockCell<Vec<usize>>,
  default_slot: Option<usize>,
  /// The slot of `pekko.actor.internal-dispatcher` when materialized in the
  /// pool (`CoordinatedShutdown.scala:715-717`, `reference.conf:638-651`).
  internal_slot: Option<usize>,
  /// Whether the system still holds its inhabitant of the default slot's
  /// dispatcher. The system's guardians run on that dispatcher, so it stays
  /// up while the system runs, as the guardian actors attached to Pekko's
  /// default dispatcher keep it up (#1513).
  system_attached: AtomicBool,
  /// Set when `default_slot` is backed by a `BootstrapSetup`
  /// [`ExecutionContextExecutor`], so internal tasks can detect whether they
  /// are running inline inside its outer `execute` loop on the calling thread
  /// while still allowing async execution contexts to run off-thread (#1229).
  default_execution_context: LockCell<Option<Arc<ExecutionContextExecutor>>>,
  /// Does what a refused ticket owes, see
  /// [`finish_rejection`](Self::finish_rejection).
  rejected: Box<dyn Fn(bool) + Send + Sync>,
}

impl DispatcherPool {
  /// A pool of the thread pool `dispatchers`, each of which makes its
  /// executor when work first comes and shuts it down when idle (#1513).
  /// The system holds an inhabitant of the shared `default_slot` until
  /// [`shutdown`](Self::shutdown). The work of a pinned default that belongs
  /// to no mailbox runs on the dispatcher `pinned_default`.
  pub(crate) fn with_dispatchers(
    dispatchers: Vec<Arc<LazyDispatcherExecutor>>,
    default_slot: Option<usize>,
    pinned_default: Option<Arc<LazyDispatcherExecutor>>,
    rejected: Box<dyn Fn(bool) + Send + Sync>,
  ) -> Self {
    let mut slots: Vec<PoolSlot> = dispatchers.into_iter().map(PoolSlot::Lazy).collect();
    let default_slot = default_slot.or_else(|| {
      let slot = slots.len();
      slots.push(PoolSlot::Lazy(pinned_default?));
      Some(slot)
    });
    Self::from_slots(slots, default_slot, rejected)
  }

  fn from_slots(slots: Vec<PoolSlot>, default_slot: Option<usize>, rejected: Box<dyn Fn(bool) + Send + Sync>) -> Self {
    let system_attached = match default_slot.and_then(|slot| slots.get(slot)) {
      | Some(PoolSlot::Lazy(dispatcher)) => {
        dispatcher.attach();
        true
      },
      | _ => false,
    };
    let next_slot = AtomicUsize::new(slots.len());
    let slots = Slots { executors: slots.into_iter().enumerate().collect(), parked: BTreeMap::new() };
    Self {
      slots: LockCell::new(SpinLockFactory.new_lock(), "DispatcherPool::slots", slots),
      next_slot,
      parked_total: AtomicUsize::new(0),
      reporting: LockCell::new(SpinLockFactory.new_lock(), "DispatcherPool::reporting", Vec::new()),
      default_slot,
      internal_slot: None,
      system_attached: AtomicBool::new(system_attached),
      default_execution_context: LockCell::new(
        SpinLockFactory.new_lock(),
        "DispatcherPool::default_execution_context",
        None,
      ),
      rejected,
    }
  }

  /// Records the slot of `pekko.actor.internal-dispatcher` (or appends a
  /// dedicated lazy executor when the internal dispatcher is pinned and
  /// distinct from the default dispatcher).
  pub(crate) fn with_internal_dispatcher(
    mut self,
    slot: Option<usize>,
    pinned_internal: Option<Arc<LazyDispatcherExecutor>>,
  ) -> Self {
    self.internal_slot = slot.or_else(|| {
      let dispatcher = pinned_internal?;
      let new_slot = self.next_slot.fetch_add(1, Ordering::AcqRel);
      self.slots.with(|slots| {
        slots.executors.insert(new_slot, PoolSlot::Lazy(dispatcher));
      });
      Some(new_slot)
    });
    self
  }

  /// Returns whether the executor of `slot` has no thread to spare. It is
  /// asked outside the lock of the slots.
  pub(crate) fn is_at_full_throttle(&self, slot: usize) -> bool {
    let executor = self.slots.with(|slots| slots.executors.get(&slot).map(PoolSlot::share));
    executor.is_some_and(|executor| executor.is_at_full_throttle())
  }

  /// Does what a ticket owes that an executor refused twice.
  ///
  /// It looks after the end of the system, as every call into the system does:
  /// once the end has been asked for, the refused ticket may have been the last
  /// thing that would. With `report` it also publishes the refusal, as Pekko
  /// publishes `"registerForExecution was rejected twice!"` (I15).
  pub(crate) fn finish_rejection(&self, report: bool) {
    (self.rejected)(report);
  }

  /// Runs `publish` unless a report of a refusal is being published already
  /// on `context` (#1564, C6), and returns whether it ran.
  ///
  /// Keyed per execution context ID (mirroring `DispatchFailureReporting`), so
  /// a nested refusal on the same context is suppressed while an independent
  /// refusal on another thread/context is still reported. Callers resolve the
  /// effective context ID from the execution host with fallback to the
  /// boundary's reentry context ID.
  pub(crate) fn publish_once(&self, context: Option<usize>, publish: impl FnOnce()) -> bool {
    let Some(context) = context.filter(|context| *context != NO_CONTEXT) else {
      publish();
      return true;
    };
    let entered = self.reporting.with(|reporting| {
      if reporting.contains(&context) {
        return false;
      }
      reporting.push(context);
      true
    });
    if !entered {
      return false;
    }
    let _done = ReportDone { reporting: &self.reporting, context };
    publish();
    true
  }

  /// Keeps a ticket of `slot` that found nothing it could run.
  pub(crate) fn park(&self, slot: usize) {
    let parked_total = &self.parked_total;
    self.slots.with(|slots| {
      if slots.executors.contains_key(&slot) {
        *slots.parked.entry(slot).or_insert(0) += 1;
        parked_total.fetch_add(1, Ordering::AcqRel);
      }
    });
  }

  /// Returns each slot that keeps a ticket together with its parked count,
  /// without walking the slots when none does.
  pub(crate) fn parked_counts(&self) -> Vec<(usize, usize)> {
    if self.parked_total.load(Ordering::Acquire) == 0 {
      return Vec::new();
    }
    self.slots.with(|slots| slots.parked.iter().map(|(&slot, &count)| (slot, count)).collect())
  }

  /// Takes one ticket kept for `slot`, returning whether there was one.
  pub(crate) fn unpark(&self, slot: usize) -> bool {
    let parked_total = &self.parked_total;
    self.slots.with(|slots| {
      let Some(count) = slots.parked.get_mut(&slot) else {
        return false;
      };
      *count -= 1;
      if *count == 0 {
        slots.parked.remove(&slot);
      }
      parked_total.fetch_sub(1, Ordering::AcqRel);
      true
    })
  }

  /// Returns the slot of the executor that runs the work of no mailbox.
  pub(crate) fn default_slot(&self) -> Option<usize> {
    self.default_slot
  }

  /// Adds `executor` and returns its slot, as for a pinned actor.
  pub(crate) fn add(&self, executor: Arc<dyn DispatcherExecutor>) -> usize {
    self.add_slot(PoolSlot::Fixed(executor))
  }

  /// Adds the thread pool `dispatcher` and returns its slot, as for a
  /// configured dispatcher that inherits the default executor (#1753).
  pub(crate) fn add_dispatcher(&self, dispatcher: Arc<LazyDispatcherExecutor>) -> usize {
    self.add_slot(PoolSlot::Lazy(dispatcher))
  }

  fn add_slot(&self, entry: PoolSlot) -> usize {
    let slot = self.next_slot.fetch_add(1, Ordering::AcqRel);
    let previous = self.slots.with(|slots| slots.executors.insert(slot, entry));
    drop(previous);
    slot
  }

  /// Attaches a mailbox to the dispatcher of `slot`, when that dispatcher
  /// shuts down when idle: the mailbox is an inhabitant until the returned
  /// attachment is released or dropped (#1513).
  pub(crate) fn attach(&self, slot: usize) -> Option<PoolAttachment> {
    self.dispatcher(slot).map(|dispatcher| PoolAttachment::shared(&dispatcher))
  }

  /// Returns the thread pool dispatcher of `slot`, or `None` for the executor
  /// of a pinned actor and for a slot that has left. Whoever holds the
  /// dispatcher can use it after the pools are gone (#2699).
  pub(crate) fn dispatcher(&self, slot: usize) -> Option<Arc<LazyDispatcherExecutor>> {
    self.slots.with(|slots| match slots.executors.get(&slot) {
      | Some(PoolSlot::Lazy(dispatcher)) => Some(Arc::clone(dispatcher)),
      | Some(PoolSlot::Fixed(_)) | None => None,
    })
  }

  /// Removes the executor of `slot` and shuts it down, as when a pinned
  /// actor stops.
  ///
  /// The tickets kept for the slot go with it: the actor's mailbox has
  /// closed, so they have nothing left to run.
  pub(crate) fn remove(&self, slot: usize) {
    let parked_total = &self.parked_total;
    let removed = self.slots.with(|slots| {
      if let Some(kept) = slots.parked.remove(&slot) {
        parked_total.fetch_sub(kept, Ordering::AcqRel);
      }
      slots.executors.remove(&slot)
    });
    if let Some(entry) = removed {
      entry.shutdown();
    }
  }

  /// Hands `ticket` to the executor of `slot`, and tries once more when it
  /// refuses it, as `Dispatcher.registerForExecution` does. Returns `false`
  /// when it refused both, or `slot` has no executor.
  pub(crate) fn dispatch(&self, slot: usize, ticket: Ticket) -> bool {
    let entry = self.slots.with(|slots| slots.executors.get(&slot).map(PoolSlot::share));
    let Some(executor) = entry.as_ref().and_then(PoolSlot::executor) else {
      return false;
    };
    // The retry reads the slot's executor again, as Pekko's reads
    // `executorService` again (`Dispatcher.registerForExecution`).
    match executor.execute(ticket) {
      | Ok(()) => true,
      | Err(refused) => match entry.as_ref().and_then(PoolSlot::executor) {
        | Some(again) => again.execute(refused.into_task()).is_ok(),
        | None => false,
      },
    }
  }

  /// Records the `BootstrapSetup` [`ExecutionContextExecutor`] backing
  /// `default_slot` so internal tasks can tell an inline nested execution on
  /// the caller's thread apart from an off-thread async execution (#1229).
  pub(crate) fn set_default_execution_context(&self, context: Arc<ExecutionContextExecutor>) {
    let previous = self.default_execution_context.with(|slot| slot.replace(context));
    drop(previous);
  }

  /// Returns whether the current execution context is inside the
  /// `BootstrapSetup` [`ExecutionContextExecutor`]'s outer handing loop.
  pub(crate) fn is_default_handing_on_current_context(&self) -> bool {
    let context = self.default_execution_context.with(|slot| match slot {
      | Some(ctx) => Some(Arc::clone(ctx)),
      | None => None,
    });
    context.is_some_and(|context| context.is_handing_on_current_context())
  }

  /// Returns whether the pool has a slot for the work of no mailbox.
  pub(crate) fn has_default_executor(&self) -> bool {
    self.default_slot.is_some_and(|slot| self.has_executor(slot))
  }

  /// Returns whether `slot` is the pool's default dispatcher slot.
  pub(crate) fn is_default_slot(&self, slot: usize) -> bool {
    self.default_slot == Some(slot)
  }

  /// Returns whether the internal dispatcher has a slot of its own, and is not
  /// the default dispatcher.
  pub(crate) fn has_separate_internal_slot(&self) -> bool {
    self.internal_slot.is_some() && self.internal_slot != self.default_slot
  }

  /// Returns whether `slot` has an executor. A pinned actor's leaves the pool
  /// when the actor stops.
  pub(crate) fn has_executor(&self, slot: usize) -> bool {
    self.slots.with(|slots| slots.executors.contains_key(&slot))
  }

  /// Hands `task` directly to the executor of `internal_slot` (falling back to
  /// `default_slot` when no separate internal dispatcher executor exists),
  /// without taking the system's permit first, as Pekko's `internalDispatcher`
  /// runs `CoordinatedShutdown` phases and timeouts
  /// (`CoordinatedShutdown.scala:715-717,741-766`, `reference.conf:638-651`).
  /// The task is an inhabitant of the dispatcher until it ends
  /// (`unbatchedExecute`), and makes its executor again after a shutdown, as
  /// after the system terminated (#1513). A refused task is tried once more
  /// (`Dispatcher.executeTask`).
  ///
  /// # Errors
  ///
  /// Returns `task` inside [`RejectedExecution`] when neither an internal nor
  /// a default pool executor exists, or the executor refused it twice.
  pub(crate) fn execute_internal(&self, task: Runnable) -> Result<(), RejectedExecution> {
    self.execute_on_any(self.internal_slot.or(self.default_slot), task)
  }

  /// Hands `task` to the executor of `default_slot`, as
  /// [`execute_internal`](Self::execute_internal) does for the internal one.
  /// The end of the system moves on there, and its termination callbacks run
  /// there (`ActorSystem.scala:1031,1335-1363`).
  ///
  /// # Errors
  ///
  /// Returns `task` inside [`RejectedExecution`] when no default pool executor
  /// exists, or the executor refused it twice.
  pub(crate) fn execute_default(&self, task: Runnable) -> Result<(), RejectedExecution> {
    self.execute_on_any(self.default_slot, task)
  }

  fn execute_on_any(&self, slot: Option<usize>, task: Runnable) -> Result<(), RejectedExecution> {
    match slot {
      | Some(slot) => self.execute_on(slot, task),
      | None => Err(RejectedExecution::new(task)),
    }
  }

  /// Hands `task` directly to the executor of `slot`, as
  /// [`execute_default`](Self::execute_default) does for the default slot:
  /// a dispatcher used as an `ExecutionContext` (`unbatchedExecute`,
  /// `AbstractDispatcher.scala:208-218`, #1750).
  ///
  /// # Errors
  ///
  /// Returns `task` inside [`RejectedExecution`] when `slot` has no executor,
  /// or the executor refused it twice.
  pub(crate) fn execute_on(&self, slot: usize, task: Runnable) -> Result<(), RejectedExecution> {
    let entry = self.slots.with(|slots| slots.executors.get(&slot).map(PoolSlot::share));
    match entry {
      | Some(entry) => entry.execute(task),
      | None => Err(RejectedExecution::new(task)),
    }
  }

  /// Shuts every executor down, for a system that terminates, after the
  /// system lets go of the default dispatcher. The tasks the executors
  /// already took still run. A task handed over afterwards makes its
  /// dispatcher's executor again, which shuts down once the task ends.
  pub(crate) fn shutdown(&self) {
    let default_slot = self.default_slot;
    let (entries, default) = self.slots.with(|slots| {
      let entries: Vec<PoolSlot> = slots.executors.values().map(PoolSlot::share).collect();
      (entries, default_slot.and_then(|slot| slots.executors.get(&slot).map(PoolSlot::share)))
    });
    if let Some(PoolSlot::Lazy(dispatcher)) = default {
      if self.system_attached.swap(false, Ordering::AcqRel) {
        dispatcher.detach();
      }
    }
    entries.iter().for_each(PoolSlot::shutdown);
  }
}
