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

//! The executor of a thread pool dispatcher, shut down once it stays without
//! inhabitants for its `shutdown-timeout`, and made again when work comes
//! back (#1513).

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::cell::UnsafeCell;
use core::mem;
use core::time::Duration;

use fraktor_actor_domain::dispatch::{CreationJoin, DispatcherLifecycle, LifecycleStep};
use fraktor_actor_port::{
  execution_host, executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure,
  RejectedExecution, Runnable, RunnableVTable, WakeSignal,
};
use portable_atomic::{AtomicBool, Ordering};

use super::{refused_task::execute_twice, LazyDispatcherPrerequisites, Refusal};
use crate::kernel::actor::scheduler::{InlineTaskExecutor, SchedulerTask, TaskExecutor, WeakScheduler};
use crate::kernel::dispatch::{calling_thread::CallerExecutor, MessageDispatcherInterceptor, DEFAULT_SHUTDOWN_TIMEOUT};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_host::effective_context_id;
use crate::kernel::sync::{Arc, LockCell, Weak};

#[cfg(test)]
#[path = "lazy_dispatcher_executor_test.rs"]
mod tests;

struct LazyState {
  executor: Option<Arc<dyn DispatcherExecutor>>,
  creation: Option<PendingCreation>,
  lifecycle: DispatcherLifecycle,
  /// Invalidates factory calls that started before a transition to idle or termination.
  generation: u64,
  terminated: bool,
}

struct PendingCreation {
  context: Option<usize>,
  waiters: Vec<Arc<dyn WakeSignal>>,
}

impl PendingCreation {
  fn wake_waiters(self) {
    for signal in self.waiters {
      signal.notify();
    }
  }
}

enum ExecutorAccess {
  Ready(Arc<dyn DispatcherExecutor>),
  Create(u64),
  Join { generation: u64, owner: Option<usize> },
  Refused,
}

/// Releases the reservation even if the factory unwinds.
struct CreationReservation<'a> {
  state: &'a LockCell<LazyState>,
  generation: u64,
}

impl Drop for CreationReservation<'_> {
  fn drop(&mut self) {
    let pending =
      self.state.with(|state| if state.generation == self.generation { state.creation.take() } else { None });
    if let Some(pending) = pending {
      pending.wake_waiters();
    }
  }
}

/// The lifecycle events that may shut the executor down or schedule its
/// shutdown.
#[derive(Clone, Copy)]
enum Event {
  Detach,
  TimerFired,
  ScheduleRefused,
  Terminate,
}

/// The executor of one thread pool dispatcher, with the inhabitants that keep
/// it alive.
///
/// Plays Pekko's `Dispatcher` with its `LazyExecutorServiceDelegate`
/// (`Dispatcher.scala:52-56, 103-113, 146-150`) and the shutdown schedule of
/// `MessageDispatcher` (`AbstractDispatcher.scala:196-305`). An attached
/// mailbox and a task that runs are inhabitants. Once the last one leaves,
/// the system's scheduler gets a shutdown action that runs after
/// `shutdown_timeout`; when it finds no inhabitant it shuts the executor
/// down, and the next caller that holds an inhabitant makes a new one with
/// the factory. The decisions are [`DispatcherLifecycle`]'s; this type takes
/// them under its lock and makes, shuts down and schedules outside it.
pub(crate) struct LazyDispatcherExecutor {
  name: String,
  /// Always there. The dispatcher may be the last owner of its factory and of its interceptor, whose drops
  /// may panic.
  factory: DropOneByOne<Option<Arc<dyn DispatcherExecutorFactory>>>,
  pinned: bool,
  executor_settings: Option<ExecutorSettings>,
  shutdown_timeout: Duration,
  scheduler: WeakScheduler,
  interceptor: DropOneByOne<Option<Arc<dyn MessageDispatcherInterceptor>>>,
  state: LockCell<LazyState>,
  this: Weak<Self>,
}

impl LazyDispatcherExecutor {
  /// A dispatcher whose executors `factory` makes with threads named after
  /// `name`, which shuts its executor down `shutdown_timeout` after its last
  /// inhabitant left, as the scheduler of the system counts it. No executor exists until an
  /// inhabitant asks for one.
  pub(crate) fn new(
    name: String,
    factory: Arc<dyn DispatcherExecutorFactory>,
    shutdown_timeout: Duration,
    prerequisites: LazyDispatcherPrerequisites<'_>,
  ) -> Arc<Self> {
    Self::build(name, factory, false, None, shutdown_timeout, prerequisites, None)
  }

  /// A pinned dispatcher whose single-thread executors `factory` makes with threads
  /// named after `name`, shutting down after `shutdown_timeout` once idle
  /// (`PinnedDispatcher.scala:30-43`). The thread follows the section `thread_pool`.
  /// Without one it is the thread of `ThreadPoolConfig()`, which stays.
  pub(crate) fn pinned(
    name: String,
    factory: Arc<dyn DispatcherExecutorFactory>,
    thread_pool: Option<ExecutorSettings>,
    shutdown_timeout: Duration,
    prerequisites: LazyDispatcherPrerequisites<'_>,
  ) -> Arc<Self> {
    Self::build(name, factory, true, thread_pool, shutdown_timeout, prerequisites, None)
  }

  /// A dispatcher as [`new`](Self::new) makes it, which reports what it does
  /// to `interceptor` (#1750).
  pub(crate) fn intercepted(
    name: String,
    factory: Arc<dyn DispatcherExecutorFactory>,
    shutdown_timeout: Duration,
    prerequisites: LazyDispatcherPrerequisites<'_>,
    interceptor: Option<Arc<dyn MessageDispatcherInterceptor>>,
  ) -> Arc<Self> {
    Self::build(name, factory, false, None, shutdown_timeout, prerequisites, interceptor)
  }

  /// The calling-thread dispatcher `name`, which runs its tasks on the thread
  /// that hands them over and has no executor to end. It still counts its actors
  /// and tasks and schedules a shutdown once the last has gone, as every
  /// `MessageDispatcher` does (`AbstractDispatcher.scala:196-305`), always one
  /// second later (`CallingThreadDispatcher.scala:172-181`). `interceptor` hears
  /// of that shutdown.
  pub(crate) fn calling_thread(
    name: String,
    prerequisites: LazyDispatcherPrerequisites<'_>,
    interceptor: Option<Arc<dyn MessageDispatcherInterceptor>>,
  ) -> Arc<Self> {
    let factory: Box<dyn DispatcherExecutorFactory> = Box::new(CallerExecutor);
    Self::build(name, Arc::from(factory), false, None, DEFAULT_SHUTDOWN_TIMEOUT, prerequisites, interceptor)
  }

  /// A dispatcher whose executors `factory` makes with optional
  /// `executor_settings` overrides (#88) and optional `interceptor`.
  pub(crate) fn with_settings(
    name: String,
    factory: Arc<dyn DispatcherExecutorFactory>,
    executor_settings: Option<ExecutorSettings>,
    shutdown_timeout: Duration,
    prerequisites: LazyDispatcherPrerequisites<'_>,
    interceptor: Option<Arc<dyn MessageDispatcherInterceptor>>,
  ) -> Arc<Self> {
    Self::build(name, factory, false, executor_settings, shutdown_timeout, prerequisites, interceptor)
  }

  fn build(
    name: String,
    factory: Arc<dyn DispatcherExecutorFactory>,
    pinned: bool,
    executor_settings: Option<ExecutorSettings>,
    shutdown_timeout: Duration,
    prerequisites: LazyDispatcherPrerequisites<'_>,
    interceptor: Option<Arc<dyn MessageDispatcherInterceptor>>,
  ) -> Arc<Self> {
    let LazyDispatcherPrerequisites { scheduler, locks } = prerequisites;
    Arc::new_cyclic(|this| Self {
      name,
      factory: DropOneByOne(Some(factory)),
      pinned,
      executor_settings,
      shutdown_timeout,
      scheduler,
      interceptor: DropOneByOne(interceptor),
      state: LockCell::new(
        locks.new_lock(),
        "LazyDispatcherExecutor::state",
        LazyState {
          executor: None,
          creation: None,
          lifecycle: DispatcherLifecycle::new(),
          generation: 0,
          terminated: false,
        },
      ),
      this: this.clone(),
    })
  }

  /// Returns what the dispatcher reports to, when anything.
  pub(crate) fn interceptor(&self) -> Option<&Arc<dyn MessageDispatcherInterceptor>> {
    self.interceptor.as_ref()
  }

  /// Adds an inhabitant: an actor attaches (`MessageDispatcher.register`).
  pub(crate) fn attach(&self) {
    self.state.with(|state| state.lifecycle.attach());
  }

  /// Removes an inhabitant (`unregister`, `taskCleanup`), and schedules the
  /// shutdown when it was the last.
  pub(crate) fn detach(&self) {
    self.apply(Event::Detach);
  }

  /// Returns the executor for a mailbox ticket, or `None` if admission
  /// closed or all inhabitants left.
  pub(crate) fn executor(&self) -> Option<Arc<dyn DispatcherExecutor>> {
    self.executor_for(false)
  }

  /// Returns whether the executor has no thread to spare. Makes the executor
  /// when there is none, as `teamWork` does by reading the lazy `executor`
  /// (`BalancingDispatcher.scala:116`, `Dispatcher.scala:53`): the answer of a
  /// new one depends on its kind. It is `false` when no executor can be had,
  /// so that the run is handed over and refused as any other.
  pub(crate) fn is_at_full_throttle(&self) -> bool {
    self.executor().is_some_and(|executor| executor.is_at_full_throttle())
  }

  /// Resolves or creates the executor for the current generation. Mailbox
  /// callers (`allow_after_terminate == false`) are refused once the
  /// dispatcher has terminated, while attached execution-context tasks may
  /// recreate the executor after termination.
  fn executor_for(&self, allow_after_terminate: bool) -> Option<Arc<dyn DispatcherExecutor>> {
    let context = effective_context_id(None);
    let mut generation = None;
    loop {
      let access = self.state.with(|state| {
        let generation = *generation.get_or_insert(state.generation);
        let retired = generation != state.generation || (!allow_after_terminate && state.terminated);
        if retired || state.lifecycle.inhabitants() == 0 {
          return ExecutorAccess::Refused;
        }
        if let Some(executor) = &state.executor {
          return ExecutorAccess::Ready(Arc::clone(executor));
        }
        match &state.creation {
          | Some(pending) => ExecutorAccess::Join { generation, owner: pending.context },
          | None => {
            state.creation = Some(PendingCreation { context, waiters: Vec::new() });
            ExecutorAccess::Create(generation)
          },
        }
      });
      match access {
        | ExecutorAccess::Ready(executor) => return Some(executor),
        | ExecutorAccess::Create(generation) => return self.create_executor(generation),
        | ExecutorAccess::Join { generation, owner } => {
          let signal = context.and_then(|_| execution_host().new_wait_signal());
          match (CreationJoin::of(owner, context, signal.is_some()), signal) {
            | (CreationJoin::Wait, Some(signal)) => self.wait_for_creation(generation, Arc::from(signal)),
            | (CreationJoin::Refuse, _) => return None,
            | _ => return self.race_executor(generation),
          }
        },
        | ExecutorAccess::Refused => return None,
      }
    }
  }

  fn wait_for_creation(&self, generation: u64, signal: Arc<dyn WakeSignal>) {
    let registered = self.state.with(|state| {
      if state.generation != generation {
        return false;
      }
      let Some(pending) = &mut state.creation else {
        return false;
      };
      pending.waiters.push(Arc::clone(&signal));
      true
    });
    if registered {
      while !signal.wait(Duration::from_secs(1)) {}
    }
  }

  fn create_from_factory(&self) -> Arc<dyn DispatcherExecutor> {
    let factory = self.factory.as_ref().expect("nobody takes the factory out");
    Arc::from(match (&self.executor_settings, self.pinned) {
      | (Some(settings), true) => factory.create_pinned_with_settings(&self.name, settings),
      | (None, true) => factory.create_pinned(&self.name),
      | (Some(settings), false) => factory.create_with_settings(&self.name, settings),
      | (None, false) => factory.create(&self.name),
    })
  }

  fn create_executor(&self, generation: u64) -> Option<Arc<dyn DispatcherExecutor>> {
    let _reservation = CreationReservation { state: &self.state, generation };
    self.install(generation, self.create_from_factory())
  }

  /// Makes an executor without the reservation, on a host that cannot wait
  /// for the one being made. The first installed is kept.
  fn race_executor(&self, generation: u64) -> Option<Arc<dyn DispatcherExecutor>> {
    self.install(generation, self.create_from_factory())
  }

  /// Installs `made` unless its generation ended or another executor is
  /// installed, and shuts it down when it is not.
  fn install(&self, generation: u64, made: Arc<dyn DispatcherExecutor>) -> Option<Arc<dyn DispatcherExecutor>> {
    let mut made = Some(made);
    let executor = self.state.with(|state| {
      if state.generation != generation {
        return None;
      }
      if state.lifecycle.ensure_executor() == LifecycleStep::CreateExecutor {
        mem::swap(&mut state.executor, &mut made);
      }
      state.executor.clone()
    });
    if let Some(unused) = made {
      unused.shutdown();
    }
    executor
  }

  /// Runs `task` on the executor, as an inhabitant that keeps the dispatcher
  /// until it ends (`taskCleanup`, `AbstractDispatcher.scala:55-64, 208-218`),
  /// and tries once more when the executor refuses it or a concurrent
  /// `terminate()` retires the generation before acceptance
  /// (`unbatchedExecute`, `Dispatcher.executeTask`).
  ///
  /// Matching Apache Pekko v2.0.0 (`AbstractDispatcher.scala:55-64, 208-218`),
  /// the inhabitant leaves only when the task runs to completion (or unwinds)
  /// or when submission fails (rejection or factory panic). Dropping an
  /// accepted task without calling `run()` does not decrement inhabitants.
  ///
  /// # Errors
  ///
  /// Returns the task when the executor cannot be obtained or refuses it
  /// twice, with the cause of the second refusal. Returns [`ExecutionFailure::NoThread`] when
  /// the executor keeps the task without a thread. Its inhabitant leaves before `Err` is
  /// returned, also for a task that is kept (`AbstractDispatcher.scala:213-217`).
  pub(crate) fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.execute_reporting(task, drop)
  }

  /// Runs `task` as [`execute`](Self::execute) does, and gives `report` the first refusal
  /// when the task is refused for good, as `Dispatcher.executeTask` logs the first
  /// exception and throws the second (`Dispatcher.scala:103-118`).
  ///
  /// # Errors
  ///
  /// As for [`execute`](Self::execute).
  pub(crate) fn execute_reporting(&self, task: Runnable, report: impl FnOnce(Refusal)) -> Result<(), ExecutionFailure> {
    // Only the drop of the dispatcher itself finds it gone. The task is refused
    // then, before it counts as an inhabitant that nothing would remove.
    let Some(target) = self.this.upgrade() else {
      let (task, refusal) = Refusal::split(RejectedExecution::new(task));
      report(refusal);
      return Err(RejectedExecution::new(task).into());
    };
    self.attach();
    let affinity_key = task.affinity_key();
    let inv =
      Arc::new(TaskInvocation { target, task: UnsafeCell::new(Some(task)), detach_claimed: AtomicBool::new(false) });
    let mut submit_guard = SubmitGuard { inv: Some(Arc::clone(&inv)) };
    let raw = Arc::into_raw(inv).cast::<()>();
    // SAFETY: `raw` is owned by this `Runnable`, which invokes either
    // `run_invocation` or `drop_invocation` at most once.
    let invocation = unsafe { Runnable::from_raw(raw, &INVOCATION_VTABLE) };
    let invocation = match affinity_key {
      | Some(key) => invocation.with_affinity_key(key),
      | None => invocation,
    };
    let result = execute_twice(invocation, |invocation| self.try_execute(invocation), report);
    if result.is_ok() {
      submit_guard.disarm();
    }
    result
  }

  fn try_execute(&self, invocation: Runnable) -> Result<(), ExecutionFailure> {
    let Some(executor) = self.executor_for(true) else {
      return Err(RejectedExecution::new(invocation).into());
    };
    executor.execute(invocation)
  }

  /// The shutdown action ran after `shutdown_timeout` (`shutdownAction.run`).
  pub(crate) fn shutdown_timer_fired(&self) {
    self.apply(Event::TimerFired);
  }

  /// The scheduler refused the shutdown action or dropped it unrun.
  pub(crate) fn shutdown_timer_lost(&self) {
    self.apply(Event::ScheduleRefused);
  }

  /// Shuts the executor down for a system that terminates. A task handed
  /// over afterwards makes a new executor, which shuts down once the task
  /// ends, as the system's scheduler then refuses the timer.
  pub(crate) fn terminate(&self) {
    self.apply(Event::Terminate);
  }

  fn apply(&self, event: Event) {
    let (step, retired, pending) = self.state.with(|state| {
      if matches!(event, Event::Terminate) {
        state.terminated = true;
      }
      let advance_generation =
        matches!(event, Event::Terminate) || (matches!(event, Event::Detach) && state.lifecycle.inhabitants() == 1);
      let pending = if advance_generation {
        state.generation = state.generation.wrapping_add(1);
        state.creation.take()
      } else {
        None
      };
      let step = match event {
        | Event::Detach => state.lifecycle.detach(),
        | Event::TimerFired => state.lifecycle.shutdown_timer_fired(),
        | Event::ScheduleRefused => state.lifecycle.schedule_refused(),
        | Event::Terminate => state.lifecycle.terminate(),
      };
      let retired = if step == LifecycleStep::ShutdownExecutor { state.executor.take() } else { None };
      (step, retired, pending)
    });
    if let Some(pending) = pending {
      pending.wake_waiters();
    }
    if let Some(executor) = retired {
      executor.shutdown();
      drop(executor);
      if let Some(interceptor) = self.interceptor() {
        interceptor.shutdown();
      }
    }
    if step == LifecycleStep::ScheduleShutdown {
      self.schedule_shutdown();
    }
  }

  /// Hands the system's scheduler the shutdown action
  /// (`scheduleShutdownAction`). When the scheduler is gone or refuses it,
  /// as after it closed, the dispatcher shuts down at once if idle.
  ///
  /// A refused action is dropped by the scheduler, and its `Drop` reports
  /// the refusal.
  fn schedule_shutdown(&self) {
    let own = if self.pinned { self.this.upgrade() } else { None };
    let timer = ShutdownTimer { target: self.this.clone(), _own: own, armed: AtomicBool::new(true) };
    let task: Arc<dyn SchedulerTask> = Arc::from(Box::new(timer) as Box<dyn SchedulerTask>);
    let inline: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
    drop(self.scheduler.schedule_once(self.shutdown_timeout, task, inline));
  }
}

impl Drop for LazyDispatcherExecutor {
  fn drop(&mut self) {
    let retired = self.state.with(|state| state.executor.take());
    if let Some(executor) = retired {
      executor.shutdown();
    }
  }
}

/// Shared single-allocation invocation state for a submitted task
/// (`AbstractDispatcher.scala:55-64, 208-218`).
///
/// The `Runnable` created via `Runnable::from_raw` owns exclusive access to
/// `task` (either `run_invocation` or `drop_invocation`, never both);
/// `SubmitGuard` only inspects `detach_claimed` and `target`.
struct TaskInvocation {
  target: Arc<LazyDispatcherExecutor>,
  task: UnsafeCell<Option<Runnable>>,
  detach_claimed: AtomicBool,
}

// SAFETY: `task` is only ever accessed by the single `Runnable` owner (either
// `run_invocation` or `drop_invocation`, mutually exclusive), never by
// `SubmitGuard`, and `Runnable: Send`.
unsafe impl Sync for TaskInvocation {}

const INVOCATION_VTABLE: RunnableVTable = RunnableVTable { run: run_invocation, drop: drop_invocation };

/// Runs the inner task and detaches its inhabitant on return or unwind if
/// `SubmitGuard` has not already claimed the detach.
///
/// # Safety
///
/// `data` must come from `Arc::into_raw` on a `TaskInvocation` whose
/// `Runnable` has not yet been run or dropped.
unsafe fn run_invocation(data: *const ()) {
  // SAFETY: `data` came from `Arc::into_raw` for this single `Runnable` owner.
  let inv = unsafe { Arc::from_raw(data.cast::<TaskInvocation>()) };
  let _cleanup = if !inv.detach_claimed.swap(true, Ordering::AcqRel) {
    Some(RunCleanup { target: Arc::clone(&inv.target) })
  } else {
    None
  };
  // SAFETY: mutually exclusive with `drop_invocation`; `SubmitGuard` never
  // touches `task`.
  if let Some(task) = unsafe { (*inv.task.get()).take() } {
    task.run();
  }
}

/// Drops an unrun task without detaching its inhabitant (#2630).
///
/// # Safety
///
/// As for [`run_invocation`].
unsafe fn drop_invocation(data: *const ()) {
  // SAFETY: `data` came from `Arc::into_raw` for this single `Runnable` owner.
  let inv = unsafe { Arc::from_raw(data.cast::<TaskInvocation>()) };
  // SAFETY: mutually exclusive with `run_invocation`; `SubmitGuard` never
  // touches `task`.
  drop(unsafe { (*inv.task.get()).take() });
}

/// Detaches the task's inhabitant if submission fails or unwinds before
/// `run_invocation` claims the detach (`AbstractDispatcher.scala:213-217`).
struct SubmitGuard {
  inv: Option<Arc<TaskInvocation>>,
}

impl SubmitGuard {
  fn disarm(&mut self) {
    self.inv = None;
  }
}

impl Drop for SubmitGuard {
  fn drop(&mut self) {
    if let Some(inv) = self.inv.take() {
      if !inv.detach_claimed.swap(true, Ordering::AcqRel) {
        inv.target.detach();
      }
    }
  }
}

/// Detaches the task's inhabitant when `TaskInvocation.run()` ends, normally
/// or via unwind (`AbstractDispatcher.scala:55-64`). Not constructed unless
/// the task actually runs.
struct RunCleanup {
  target: Arc<LazyDispatcherExecutor>,
}

impl Drop for RunCleanup {
  fn drop(&mut self) {
    self.target.detach();
  }
}

/// The shutdown action of a dispatcher (`shutdownAction`), a task the
/// scheduler runs on close (`Scheduler.TaskRunOnClose`). Dropped without
/// running, it counts as refused, so that no dispatcher waits for a timer
/// that never comes.
struct ShutdownTimer {
  target: Weak<LazyDispatcherExecutor>,
  /// A pinned dispatcher, which has left the pools of the system together with its
  /// actor. The scheduler keeps it until it has shut down, as it keeps the
  /// `shutdownAction` of Pekko (`AbstractDispatcher.scala:277-305`).
  _own: Option<Arc<LazyDispatcherExecutor>>,
  armed: AtomicBool,
}

impl ShutdownTimer {
  fn disarm(&self) -> bool {
    self.armed.swap(false, Ordering::AcqRel)
  }
}

impl SchedulerTask for ShutdownTimer {
  fn run(&self) {
    if self.disarm() {
      if let Some(target) = self.target.upgrade() {
        target.shutdown_timer_fired();
      }
    }
  }

  fn runs_on_close(&self) -> bool {
    true
  }
}

impl Drop for ShutdownTimer {
  fn drop(&mut self) {
    if self.disarm() {
      if let Some(target) = self.target.upgrade() {
        target.shutdown_timer_lost();
      }
    }
  }
}
