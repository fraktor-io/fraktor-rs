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
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::time::Duration;

use portable_atomic::{AtomicBool, Ordering};

use super::actor_cell::ActorCell;
use super::executor_value::ACTOR_LOG_CLASS;
use crate::kernel::actor::logging::{Error, EventSink};
use crate::kernel::actor::scheduler::{TaskExecutor, WeakScheduler};
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::dispatch::{
  calling_thread::ManualExecutor, pool::LazyDispatcherExecutor, DispatchFailureReporting, DEFAULT_SHUTDOWN_TIMEOUT,
};
use crate::kernel::event::EventStream;
use crate::kernel::execution_host::{catch_unwind, describe_panic_payload, ignore_unwind};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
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
  /// The default slot of the system's pools.
  PoolDefault(Arc<ManualExecutor<ActorCell>>),
  /// A slot of the system's pools other than the default one.
  PoolSlot(Arc<ManualExecutor<ActorCell>>, usize),
  /// The executor the boundary's factory makes.
  Boundary(Arc<LazyDispatcherExecutor>),
  /// The system that owned the pools is gone.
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
/// slot, tasks are submitted to that pool's default dispatcher. Otherwise,
/// when the shard boundary provides a [`DispatcherExecutorFactory`], the
/// tasks run on a [`LazyDispatcherExecutor`] of that factory. A task on a
/// thread pool dispatcher keeps it alive while it runs. The dispatcher
/// creates its executor on demand, including after system termination, and
/// shuts it down once idle (#1513). On a `no_std` boundary with neither a pool
/// nor a factory, tasks run inline and catch panics through the execution host.
pub(crate) struct DispatcherExecutionContext {
  pool_name: String,
  manual: Weak<ManualExecutor<ActorCell>>,
  event_stream: Arc<LockCell<Option<EventStream>>>,
  event_sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
  boundary_factory: Option<Arc<dyn DispatcherExecutorFactory>>,
  boundary_executor: LockCell<Option<Arc<LazyDispatcherExecutor>>>,
  scheduler: WeakScheduler,
  shutdown_timeout: LockCell<Duration>,
  pool_backed: AtomicBool,
  /// Live dedicated pinned execution-context dispatchers created via
  /// `on_pinned`, tracked weakly so system termination shuts them down without
  /// retaining dropped contexts or adding `DispatcherPool` slots (#154).
  pinned_executors: LockCell<Vec<Weak<LazyDispatcherExecutor>>>,
  /// The dispatcher the tasks go to, when it is not the default one (#1750).
  bound: Option<Bound>,
}

/// A dispatcher other than the default one, used as an execution context.
enum Bound {
  /// The thread pool dispatcher whose executor is this slot of the pools.
  Slot(usize),
  /// A dedicated single-thread lazy dispatcher for a pinned execution context
  /// (`PinnedDispatcherConfigurator.dispatcher()`, `Dispatchers.scala:395-404`).
  Dedicated(Arc<LazyDispatcherExecutor>),
  /// The calling-thread dispatcher, which runs each task on the thread that
  /// hands it over (`CallingThreadDispatcher.executeTask`,
  /// `testkit/.../CallingThreadDispatcher.scala:248`).
  CallingThread,
}

impl DispatcherExecutionContext {
  /// Creates an execution context backed by `manual`'s default dispatcher
  /// executor, or lazily by `boundary_factory` when `manual` has no pool,
  /// whose idle executor `scheduler` times out.
  pub(crate) fn new(
    pool_name: String,
    manual: Weak<ManualExecutor<ActorCell>>,
    event_sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
    boundary_factory: Option<Arc<dyn DispatcherExecutorFactory>>,
    scheduler: WeakScheduler,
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
      boundary_executor,
      scheduler,
      shutdown_timeout: LockCell::new(
        SpinLockFactory.new_lock(),
        "DispatcherExecutionContext::shutdown_timeout",
        DEFAULT_SHUTDOWN_TIMEOUT,
      ),
      pool_backed: AtomicBool::new(false),
      pinned_executors: LockCell::new(
        SpinLockFactory.new_lock(),
        "DispatcherExecutionContext::pinned_executors",
        Vec::new(),
      ),
      bound: None,
    }
  }

  /// The execution context of the thread pool dispatcher whose executor is
  /// `slot` of the system's pools, reporting failures where this one does.
  ///
  /// Mirrors a `MessageDispatcher` used as an `ExecutionContext`
  /// (`AbstractDispatcher.scala:142, 208-218`): a task is an inhabitant of the
  /// dispatcher until it ends, and makes its executor again after a shutdown.
  pub(super) fn on_slot(&self, slot: usize) -> Self {
    self.bound_to(Bound::Slot(slot))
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
    self.bound_to(Bound::Dedicated(dispatcher))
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
      boundary_executor: LockCell::new(
        SpinLockFactory.new_lock(),
        "DispatcherExecutionContext::boundary_executor",
        None,
      ),
      scheduler: self.scheduler.clone(),
      shutdown_timeout: LockCell::new(
        SpinLockFactory.new_lock(),
        "DispatcherExecutionContext::shutdown_timeout",
        DEFAULT_SHUTDOWN_TIMEOUT,
      ),
      pool_backed: AtomicBool::new(true),
      pinned_executors: LockCell::new(
        SpinLockFactory.new_lock(),
        "DispatcherExecutionContext::pinned_executors",
        Vec::new(),
      ),
      bound: Some(bound),
    }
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

  /// Returns whether the system has installed threads for its default
  /// dispatcher.
  pub(super) fn has_default_pool(&self) -> bool {
    let installed =
      |manual: Arc<ManualExecutor<ActorCell>>| manual.pool().is_some_and(|pool| pool.has_default_executor());
    self.pool_backed.load(Ordering::Acquire) || self.manual.upgrade().is_some_and(installed)
  }

  /// Returns whether work that the caller has for this dispatcher leaves the
  /// caller's thread: the dispatcher has threads, or the caller is the
  /// scheduler's own thread and the boundary makes others. A drive by hand
  /// runs the work it takes out itself, so it also delivers what that sends
  /// (#938).
  pub(super) fn takes_scheduled_work(&self) -> bool {
    self.has_default_pool() || (self.boundary_factory.is_some() && self.scheduler.is_ticking_here())
  }

  /// Records that the system installed a default dispatcher pool executor, so
  /// submissions after the system shuts down or is dropped are rejected rather
  /// than falling back to inline execution.
  pub(crate) fn mark_pool_backed(&self) {
    self.pool_backed.store(true, Ordering::Release);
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
      | Some(Bound::Dedicated(dispatcher)) => return ResolvedExecutor::Boundary(Arc::clone(dispatcher)),
      | Some(Bound::CallingThread) => return ResolvedExecutor::Inline,
      | None => {},
    }
    if let Some(manual) = self.manual.upgrade() {
      if manual.pool().is_some_and(|pool| pool.has_default_executor()) {
        self.pool_backed.store(true, Ordering::Release);
        return ResolvedExecutor::PoolDefault(manual);
      }
    }
    if self.pool_backed.load(Ordering::Acquire) {
      return ResolvedExecutor::Gone;
    }
    let Some(factory) = self.boundary_factory.as_ref() else {
      return ResolvedExecutor::Inline;
    };
    let existing = self.boundary_executor.with(|slot| slot.as_ref().map(Arc::clone));
    if let Some(dispatcher) = existing {
      return ResolvedExecutor::Boundary(dispatcher);
    }
    let made = LazyDispatcherExecutor::new(
      self.pool_name.clone(),
      Arc::clone(factory),
      self.shutdown_timeout.with(|timeout| *timeout),
      self.scheduler.clone(),
    );
    let (chosen, spare) = self.boundary_executor.with(|slot| match slot {
      | Some(existing) => (Arc::clone(existing), Some(made)),
      | None => {
        *slot = Some(Arc::clone(&made));
        (made, None)
      },
    });
    drop(spare);
    ResolvedExecutor::Boundary(chosen)
  }

  /// Wraps `task` as `TaskInvocation.run` does (`AbstractDispatcher.scala:58-63`):
  /// a panic is logged and goes no further. `keep_alive` is released once the task
  /// has ended.
  pub(super) fn invocation(
    &self,
    task: Box<dyn FnOnce() + Send>,
    keep_alive: Option<Arc<LazyDispatcherExecutor>>,
  ) -> Runnable {
    let event_stream = Arc::clone(&self.event_stream);
    let event_sink = Arc::clone(&self.event_sink);
    Runnable::new(move || {
      let keep_alive = keep_alive;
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
      drop(keep_alive);
    })
  }

  /// Logs that an executor refused a task twice and panics, as
  /// `Dispatcher.executeTask` logs and throws (`Dispatcher.scala:111-115`).
  pub(super) fn reject_twice(&self) -> ! {
    let error = Error::new(String::from(DISPATCHER_LOG_SOURCE), ACTOR_LOG_CLASS, EXECUTE_TASK_REJECTED_TWICE);
    publish_error(&self.event_stream, &self.event_sink, error);
    panic!("{EXECUTE_TASK_REJECTED_TWICE}");
  }
}

impl TaskExecutor for DispatcherExecutionContext {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    let resolved = self.resolve_executor();
    let keep_alive = match (&self.bound, &resolved) {
      | (Some(Bound::Dedicated(_)), ResolvedExecutor::Boundary(dispatcher)) => Some(Arc::clone(dispatcher)),
      | _ => None,
    };
    let invocation = self.invocation(task, keep_alive);
    let refused = match resolved {
      | ResolvedExecutor::PoolDefault(manual) => match manual.pool() {
        | Some(pool) => pool.execute_default(invocation).err(),
        | None => None,
      },
      | ResolvedExecutor::PoolSlot(manual, slot) => match manual.pool() {
        | Some(pool) => pool.execute_on(slot, invocation).err(),
        | None => None,
      },
      | ResolvedExecutor::Boundary(dispatcher) => dispatcher.execute(invocation).err(),
      | ResolvedExecutor::Gone => Some(RejectedExecution::new(invocation)),
      | ResolvedExecutor::Inline => {
        invocation.run();
        None
      },
    };
    if let Some(refused) = refused {
      drop(refused);
      self.reject_twice();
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
