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

//! The [`TaskExecutor`] of a dispatcher (`ActorSystem.executionContext`, and
//! a `MessageDispatcher` used as an `ExecutionContext`).

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::any::{self, Any};
use core::time::Duration;

use super::actor_cell::ActorCell;
use super::executor_value::ACTOR_LOG_CLASS;
use crate::kernel::actor::logging::{Error, EventSink};
use crate::kernel::actor::scheduler::{TaskExecutor, WeakScheduler};
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::dispatch::{
  calling_thread::ManualExecutor,
  pool::{LazyDispatcherExecutor, LazyDispatcherPrerequisites},
  thread_pool_builder::SystemThreadNumbers,
  DispatchFailureReporting, DEFAULT_SHUTDOWN_TIMEOUT,
};
use crate::kernel::event::EventStream;
use crate::kernel::execution_context::Detour;
use crate::kernel::execution_host::{catch_unwind, describe_panic_payload, ignore_unwind};
use crate::kernel::sync::{Arc, LockCell, SetOnce, SpinLockFactory, Weak};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{DispatcherExecutorFactory, RejectedExecution, Runnable};

#[cfg(test)]
#[path = "dispatcher_execution_context_test.rs"]
mod tests;

/// The log source of `org.apache.pekko.dispatch.Dispatcher` (`getClass.getName`).
pub(crate) const DISPATCHER_LOG_SOURCE: &str = "org.apache.pekko.dispatch.Dispatcher";

/// The log source of `org.apache.pekko.dispatch.TaskInvocation.run`.
pub(crate) const TASK_INVOCATION_LOG_SOURCE: &str = "TaskInvocation";

/// The message reported when `Dispatcher.executeTask` is rejected twice.
pub(crate) const EXECUTE_TASK_REJECTED_TWICE: &str = "executeTask was rejected twice!";

enum ResolvedExecutor {
  /// A dispatcher, whether or not its system still exists.
  Dispatcher(Arc<LazyDispatcherExecutor>),
  /// The executor of a pinned actor, by its slot of the system's pools.
  PoolSlot(Arc<ManualExecutor<ActorCell>>, usize),
  /// The system that owned the executor of a pinned actor is gone.
  Gone,
  Inline,
}

/// Runs submitted tasks on the default dispatcher's executor,
/// mirroring Pekko's `Dispatcher.executeTask` (`Dispatcher.scala:103-113`),
/// `TaskInvocation.run` (`AbstractDispatcher.scala:58-64`), and
/// `MessageDispatcher.reportFailure` (`AbstractDispatcher.scala:220-224`).
///
/// When the system has an installed
/// [`DispatcherPool`](crate::kernel::dispatch::pool::DispatcherPool) with a default
/// slot, tasks are submitted to the default dispatcher of that pool. Otherwise,
/// when the shard boundary provides a [`DispatcherExecutorFactory`], the
/// tasks run on a [`LazyDispatcherExecutor`] of that factory. A task on a
/// thread pool dispatcher keeps it alive while it runs. The dispatcher
/// creates its executor on demand, also after its system has terminated or is
/// dropped, and shuts it down once idle (#1513, #2699). On a `no_std` boundary with neither a pool
/// nor a factory, tasks run inline and catch panics through the execution host.
pub(crate) struct DispatcherExecutionContext {
  pool_name: String,
  manual: Weak<ManualExecutor<ActorCell>>,
  event_stream: Arc<LockCell<Option<EventStream>>>,
  event_sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
  boundary_factory: Option<Arc<dyn DispatcherExecutorFactory>>,
  /// Numbers the threads that `boundary_factory` leads to, once the system has
  /// installed its counter.
  thread_numbers: SetOnce<SystemThreadNumbers>,
  boundary_executor: LockCell<Option<Arc<LazyDispatcherExecutor>>>,
  scheduler: WeakScheduler,
  /// Makes the locks of the dispatcher that `boundary_factory` gives threads.
  locks: Arc<dyn LockFactory>,
  shutdown_timeout: LockCell<Duration>,
  /// The default dispatcher, once the system has made one with threads. The
  /// context holds it, so that tasks still run after the system is dropped
  /// (#2699).
  default_dispatcher: SetOnce<Arc<LazyDispatcherExecutor>>,
  /// Live dedicated pinned execution-context dispatchers created via
  /// `on_pinned`, tracked weakly so system termination shuts them down without
  /// retaining dropped contexts or adding `DispatcherPool` slots (#154).
  pinned_executors: LockCell<Vec<Weak<LazyDispatcherExecutor>>>,
  /// The dispatcher the tasks go to, when it is not the default one (#1750).
  bound: Option<Bound>,
  /// The detour of the system, which its dispatchers share.
  detour: Arc<SetOnce<Detour>>,
}

/// A dispatcher other than the default one, used as an execution context.
enum Bound {
  /// The executor of a pinned actor, which is this slot of the pools until
  /// the actor stops.
  Slot(usize),
  /// The dispatcher itself, as a Pekko `ExecutionContext` is the
  /// `MessageDispatcher`: it outlives its system for whoever holds it (#2699).
  Dispatcher(Arc<LazyDispatcherExecutor>),
  /// The calling-thread dispatcher, which runs each task on the thread that
  /// hands it over (`CallingThreadDispatcher.executeTask`,
  /// `testkit/.../CallingThreadDispatcher.scala:248`).
  CallingThread,
}

impl DispatcherExecutionContext {
  /// Creates the execution context of the default dispatcher: the one that
  /// [`install_default`](Self::install_default) gives, and else one that
  /// `boundary_factory` makes executors for, whose idle executor `scheduler`
  /// times out and `locks` makes the locks of. `manual` has the pinned actors'
  /// executors.
  pub(crate) fn new(
    pool_name: String,
    manual: Weak<ManualExecutor<ActorCell>>,
    event_sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
    boundary_factory: Option<Arc<dyn DispatcherExecutorFactory>>,
    scheduler: WeakScheduler,
    locks: Arc<dyn LockFactory>,
  ) -> Self {
    let event_stream =
      Arc::new(LockCell::new(SpinLockFactory.new_lock(), "DispatcherExecutionContext::event_stream", None));
    let boundary_executor =
      LockCell::new(SpinLockFactory.new_lock(), "DispatcherExecutionContext::boundary_executor", None);
    Self {
      pool_name,
      manual,
      event_stream,
      event_sink,
      boundary_factory,
      thread_numbers: SetOnce::new(),
      boundary_executor,
      scheduler,
      locks,
      shutdown_timeout: LockCell::new(
        SpinLockFactory.new_lock(),
        "DispatcherExecutionContext::shutdown_timeout",
        DEFAULT_SHUTDOWN_TIMEOUT,
      ),
      default_dispatcher: SetOnce::new(),
      pinned_executors: LockCell::new(
        SpinLockFactory.new_lock(),
        "DispatcherExecutionContext::pinned_executors",
        Vec::new(),
      ),
      bound: None,
      detour: Arc::new(SetOnce::new()),
    }
  }

  /// The execution context of the dispatcher that is `slot` of the system's
  /// pools, reporting failures where this one does. It holds a thread pool
  /// dispatcher, and only names the executor of a pinned actor.
  ///
  /// Mirrors a `MessageDispatcher` used as an `ExecutionContext`
  /// (`AbstractDispatcher.scala:142, 208-218`): a task is an inhabitant of the
  /// dispatcher until it ends, and makes its executor again after a shutdown.
  pub(super) fn on_slot(&self, slot: usize) -> Self {
    let dispatcher = self.manual.upgrade().and_then(|manual| manual.pool()?.dispatcher(slot));
    dispatcher.map_or_else(|| self.bound_to(Bound::Slot(slot)), |dispatcher| self.on_dispatcher(dispatcher))
  }

  /// The execution context of `dispatcher`, which it holds, reporting failures
  /// where this one does.
  pub(super) fn on_dispatcher(&self, dispatcher: Arc<LazyDispatcherExecutor>) -> Self {
    self.bound_to(Bound::Dispatcher(dispatcher))
  }

  /// The execution context of a pinned dispatcher lookup: tasks run on the
  /// dedicated single-thread lazy `dispatcher`, which shuts down after its
  /// `shutdown-timeout` once idle and is tracked weakly for system termination
  /// without allocating a `DispatcherPool` slot (#154).
  pub(super) fn on_pinned(&self, dispatcher: Arc<LazyDispatcherExecutor>) -> Self {
    let weak = Arc::downgrade(&dispatcher);
    self.pinned_executors.with(|list| {
      list.retain(|entry| entry.strong_count() > 0);
      list.push(weak);
    });
    self.on_dispatcher(dispatcher)
  }

  /// The execution context of the calling-thread dispatcher: a task runs on
  /// the thread that hands it over, and its failure is reported where this
  /// context reports.
  pub(super) fn on_calling_thread(&self) -> Self {
    self.bound_to(Bound::CallingThread)
  }

  fn bound_to(&self, bound: Bound) -> Self {
    Self {
      pool_name: self.pool_name.clone(),
      manual: self.manual.clone(),
      event_stream: Arc::clone(&self.event_stream),
      event_sink: Arc::clone(&self.event_sink),
      boundary_factory: None,
      thread_numbers: SetOnce::new(),
      boundary_executor: LockCell::new(
        SpinLockFactory.new_lock(),
        "DispatcherExecutionContext::boundary_executor",
        None,
      ),
      scheduler: self.scheduler.clone(),
      locks: Arc::clone(&self.locks),
      shutdown_timeout: LockCell::new(
        SpinLockFactory.new_lock(),
        "DispatcherExecutionContext::shutdown_timeout",
        DEFAULT_SHUTDOWN_TIMEOUT,
      ),
      default_dispatcher: SetOnce::new(),
      pinned_executors: LockCell::new(
        SpinLockFactory.new_lock(),
        "DispatcherExecutionContext::pinned_executors",
        Vec::new(),
      ),
      bound: Some(bound),
      detour: Arc::clone(&self.detour),
    }
  }

  /// The threads of this dispatcher as an execution context, when it has any. It holds
  /// them, and not the detour of the system, which holds this context.
  pub(super) fn threads(&self) -> Option<Self> {
    match self.resolve_executor() {
      | ResolvedExecutor::Dispatcher(dispatcher) => {
        Some(Self { detour: Arc::new(SetOnce::new()), ..self.on_dispatcher(dispatcher) })
      },
      | ResolvedExecutor::PoolSlot(..) | ResolvedExecutor::Gone | ResolvedExecutor::Inline => None,
    }
  }

  /// Gives the dispatchers of the system their detour.
  pub(super) fn install_detour(&self, detour: Detour) {
    drop(self.detour.set(Box::new(detour)));
  }

  /// Runs `task` on this dispatcher, and reports a dispatcher that refuses it
  /// instead of unwinding, as Pekko's timer thread does and goes on
  /// (`LightArrayRevolverScheduler.scala:403-414`).
  pub(super) fn execute_or_report(&self, task: Box<dyn FnOnce() + Send>) {
    if let Err(payload) = catch_unwind(|| self.execute(task)) {
      let (cause_type, message) = describe_panic_payload(payload.as_ref());
      ignore_unwind(|| self.report_failure_with_cause(message.as_deref(), cause_type, Some(payload)));
    }
  }

  /// The scheduler of the system.
  pub(super) fn scheduler(&self) -> &WeakScheduler {
    &self.scheduler
  }

  /// Returns whether the system has installed threads for its default
  /// dispatcher.
  pub(super) fn has_default_pool(&self) -> bool {
    self.bound.is_some() || self.default_dispatcher.get().is_some()
  }

  /// Returns whether work that the caller has for this dispatcher leaves the
  /// caller's thread: the dispatcher has threads, or the caller is the
  /// scheduler's own thread and the boundary makes others. A drive by hand
  /// runs the work it takes out itself, so it also delivers what that sends
  /// (#938).
  pub(super) fn takes_scheduled_work(&self) -> bool {
    self.has_default_pool() || (self.boundary_factory.is_some() && self.scheduler.is_ticking_here())
  }

  /// Gives the default `dispatcher` that the system made. Tasks run on it
  /// from now on, also after the system is dropped, and never inline.
  pub(crate) fn install_default(&self, dispatcher: Arc<LazyDispatcherExecutor>) {
    drop(self.default_dispatcher.set(Box::new(dispatcher)));
  }

  /// Gives the threads of the boundary executor the counter of the system.
  pub(super) fn install_thread_numbers(&self, numbers: SystemThreadNumbers) {
    drop(self.thread_numbers.set(Box::new(numbers)));
  }

  /// Sets the `shutdown-timeout` of the boundary executor the context makes,
  /// the default dispatcher's.
  pub(crate) fn set_shutdown_timeout(&self, timeout: Duration) {
    self.shutdown_timeout.with(|slot| *slot = timeout);
  }

  /// Installs the event stream failures are published to.
  pub(crate) fn set_event_stream(&self, stream: EventStream) {
    let previous = self.event_stream.with(|slot| slot.replace(stream));
    drop(previous);
  }

  /// Shuts down the boundary executor and any live pinned execution-context
  /// dispatchers, for system termination. A task submitted afterwards makes
  /// its executor again, and it shuts down once the task ends.
  pub(crate) fn shutdown(&self) {
    let dispatcher = self.boundary_executor.with(|slot| slot.as_ref().map(Arc::clone));
    if let Some(dispatcher) = dispatcher {
      dispatcher.terminate();
    }
    let pinned: Vec<Arc<LazyDispatcherExecutor>> = self.pinned_executors.with(|list| {
      let live = list.iter().filter_map(Weak::upgrade).collect();
      list.clear();
      live
    });
    for dispatcher in pinned {
      dispatcher.terminate();
    }
  }

  fn resolve_executor(&self) -> ResolvedExecutor {
    match &self.bound {
      | Some(Bound::Slot(slot)) => {
        return match self.manual.upgrade() {
          | Some(manual) => ResolvedExecutor::PoolSlot(manual, *slot),
          | None => ResolvedExecutor::Gone,
        };
      },
      | Some(Bound::Dispatcher(dispatcher)) => return ResolvedExecutor::Dispatcher(Arc::clone(dispatcher)),
      | Some(Bound::CallingThread) => return ResolvedExecutor::Inline,
      | None => {},
    }
    if let Some(dispatcher) = self.default_dispatcher.get() {
      return ResolvedExecutor::Dispatcher(Arc::clone(dispatcher));
    }
    let Some(factory) = self.boundary_factory.as_ref() else {
      return ResolvedExecutor::Inline;
    };
    let existing = self.boundary_executor.with(|slot| slot.as_ref().map(Arc::clone));
    if let Some(dispatcher) = existing {
      return ResolvedExecutor::Dispatcher(dispatcher);
    }
    let factory = Arc::clone(factory);
    let factory = match self.thread_numbers.get() {
      | Some(numbers) => numbers.for_threads_of(factory),
      | None => factory,
    };
    let made = LazyDispatcherExecutor::new(
      self.pool_name.clone(),
      factory,
      self.shutdown_timeout.with(|timeout| *timeout),
      LazyDispatcherPrerequisites { scheduler: self.scheduler.clone(), locks: &*self.locks },
    );
    let (chosen, spare) = self.boundary_executor.with(|slot| match slot {
      | Some(existing) => (Arc::clone(existing), Some(made)),
      | None => {
        *slot = Some(Arc::clone(&made));
        (made, None)
      },
    });
    drop(spare);
    ResolvedExecutor::Dispatcher(chosen)
  }

  /// Wraps `task` as `TaskInvocation.run` does (`AbstractDispatcher.scala:58-63`):
  /// a panic is logged and goes no further.
  pub(super) fn invocation(&self, task: Box<dyn FnOnce() + Send>) -> Runnable {
    let event_stream = Arc::clone(&self.event_stream);
    let event_sink = Arc::clone(&self.event_sink);
    Runnable::new(move || {
      if let Err(payload) = catch_unwind(task) {
        let (cause_type, message) = describe_panic_payload(payload.as_ref());
        // `TaskInvocation.run` logs `e.getMessage`, which is also the cause's
        // own message (AbstractDispatcher.scala:62).
        let error = Error::with_cause_and_message(
          String::from(cause_type),
          message.clone(),
          String::from(TASK_INVOCATION_LOG_SOURCE),
          ACTOR_LOG_CLASS,
          message.as_deref(),
        )
        .with_captured_cause(ErrorCause::from_payload(payload));
        publish_error(&event_stream, &event_sink, error);
      }
    })
  }

  /// Hands `task` to the executor, which gets it a second time when it refuses it.
  ///
  /// # Errors
  ///
  /// Returns the first refusal when the executor refused twice.
  fn submit(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    let resolved = self.resolve_executor();
    let invocation = self.invocation(task);
    match resolved {
      | ResolvedExecutor::PoolSlot(manual, slot) => match manual.pool() {
        | Some(pool) => pool.execute_on(slot, invocation),
        | None => Ok(()),
      },
      | ResolvedExecutor::Dispatcher(dispatcher) => dispatcher.execute(invocation),
      | ResolvedExecutor::Gone => Err(RejectedExecution::new(invocation)),
      | ResolvedExecutor::Inline => {
        invocation.run();
        Ok(())
      },
    }
  }

  /// Logs that an executor refused a task twice without panicking. `first` is the
  /// refusal of the first attempt, as in Pekko (`Dispatcher.scala:112`).
  fn log_reject_twice(&self, first: RejectedExecution) {
    let (task, refusal) = first.split_task();
    drop(task);
    let error = Error::with_cause_and_message(
      String::from(any::type_name::<RejectedExecution>()),
      Some(refusal.to_string()),
      String::from(DISPATCHER_LOG_SOURCE),
      ACTOR_LOG_CLASS,
      Some(EXECUTE_TASK_REJECTED_TWICE),
    )
    .with_captured_cause(ErrorCause::from_payload(Box::new(refusal)));
    publish_error(&self.event_stream, &self.event_sink, error);
  }

  /// Submits the system termination callbacks task on the default dispatcher.
  /// Returns `false` after logging `executeTask was rejected twice!` if the
  /// executor refused the task twice (`Dispatcher.scala:103-118`, design §4.4).
  pub(crate) fn try_execute_termination_task(&self, task: Box<dyn FnOnce() + Send>) -> bool {
    self.submit(task).map_err(|first| self.log_reject_twice(first)).is_ok()
  }

  /// Logs that an executor refused a task twice and panics, as
  /// `Dispatcher.executeTask` logs and throws (`Dispatcher.scala:103-118`).
  pub(super) fn reject_twice(&self, first: RejectedExecution) -> ! {
    self.log_reject_twice(first);
    panic!("{EXECUTE_TASK_REJECTED_TWICE}");
  }
}

impl TaskExecutor for DispatcherExecutionContext {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    if let Err(first) = self.submit(task) {
      self.reject_twice(first);
    }
  }

  fn report_failure(&self, message: Option<&str>) {
    let error = Error::without_cause(String::from(DISPATCHER_LOG_SOURCE), ACTOR_LOG_CLASS, message);
    publish_error(&self.event_stream, &self.event_sink, error);
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    // `reportFailure` logs `t.getMessage`, which is also the cause's own
    // message (AbstractDispatcher.scala:223).
    let mut error = Error::with_cause_and_message(
      String::from(cause_type),
      message.map(String::from),
      String::from(DISPATCHER_LOG_SOURCE),
      ACTOR_LOG_CLASS,
      message,
    );
    if let Some(cause) = cause {
      error = error.with_captured_cause(ErrorCause::from_payload(cause));
    }
    publish_error(&self.event_stream, &self.event_sink, error);
  }

  fn report_task_failure(&self, message: Option<&str>, cause_type: &'static str, cause: Option<Box<dyn Any + Send>>) {
    // `TaskInvocation.run` logs with source `"TaskInvocation"`
    // (`dispatch/AbstractDispatcher.scala:55-64`).
    let mut error = Error::with_cause_and_message(
      String::from(cause_type),
      message.map(String::from),
      String::from(TASK_INVOCATION_LOG_SOURCE),
      ACTOR_LOG_CLASS,
      message,
    );
    if let Some(cause) = cause {
      error = error.with_captured_cause(ErrorCause::from_payload(cause));
    }
    publish_error(&self.event_stream, &self.event_sink, error);
  }

  fn detour(&self) -> Option<&Detour> {
    self.detour.get()
  }
}

fn publish_error(
  event_stream: &LockCell<Option<EventStream>>,
  event_sink: &LockCell<Option<Arc<dyn EventSink>>>,
  error: Error,
) {
  let stream = event_stream.with(|stream| stream.clone());
  if let Some(stream) = stream {
    DispatchFailureReporting::report(&stream, error.clone());
  }
  let sink = event_sink.with(|sink| sink.clone());
  if let Some(sink) = sink {
    sink.publish(&error);
  }
}
