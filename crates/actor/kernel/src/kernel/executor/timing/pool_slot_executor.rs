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

//! The dispatcher of an actor as the executor of the tasks it schedules.

use alloc::boxed::Box;
use core::any::Any;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::dispatch::pool::DispatcherPool;
use crate::kernel::execution_context::Detour;
use crate::kernel::executor::actor_cell::ActorCell;
use crate::kernel::executor::dispatcher_execution_context::DispatcherExecutionContext;
use crate::kernel::executor::executor_value::SharedTables;
use crate::kernel::sync::{Arc, Weak};

/// Runs tasks on the thread of a pinned actor, one slot of the system's pools.
///
/// The slot leaves the pools when the actor stops. A task that comes later runs
/// on the default dispatcher
/// (`docs/pekko-differences/2399-pinned-late-task.yaml`).
struct PoolSlotExecutor {
  pools: Weak<ManualExecutor<ActorCell>>,
  slot: usize,
  dispatcher: Arc<DispatcherExecutionContext>,
  default: Arc<dyn TaskExecutor>,
}

impl SharedTables {
  /// Returns the executor for the tasks `actor` schedules: its
  /// [dispatcher](Self::dispatcher_of), and the default task executor of the
  /// system when that is the default dispatcher. An actor whose dispatcher has no
  /// threads is driven by hand, as the default dispatcher is then.
  pub(crate) fn task_executor_of(&self, actor: &ActorRef) -> Arc<dyn TaskExecutor> {
    let default = self.default_task_executor();
    self.own_dispatcher_of(actor, &default).unwrap_or(default)
  }

  /// Returns the dispatcher `actor` runs on, as an execution context
  /// (`ActorContext.dispatcher`, `ActorCell.scala:177`).
  ///
  /// The default dispatcher is the execution context of the system: a task runs
  /// on the threads of that one, whichever thread brings it.
  pub(crate) fn dispatcher_of(&self, actor: &ActorRef) -> Arc<dyn TaskExecutor> {
    let default = self.execution_context();
    self.own_dispatcher_of(actor, &default).unwrap_or(default)
  }

  /// Returns the dispatcher of `actor`, or `None` for the default one. Late tasks
  /// of a pinned actor go to `default`.
  ///
  /// A calling-thread dispatcher runs a task on the thread that brings it
  /// (`CallingThreadDispatcher.scala:248`). A thread pool dispatcher is held, so
  /// the task runs on it whenever it comes (`Dispatcher.scala:103-118`).
  fn own_dispatcher_of(&self, actor: &ActorRef, default: &Arc<dyn TaskExecutor>) -> Option<Arc<dyn TaskExecutor>> {
    let mailbox = actor.mailbox_endpoint()?;
    let pool = self.manual.pool();
    let default_slot = pool.and_then(DispatcherPool::default_slot);
    let dispatcher = &self.dispatcher_execution_context;
    let executor: Box<dyn TaskExecutor> = match mailbox.pool_slot() {
      | Some(slot) if Some(slot) == default_slot => return None,
      | Some(slot) => match pool.and_then(|pool| pool.dispatcher(slot)) {
        | Some(held) => Box::new(dispatcher.on_dispatcher(held)),
        | None => Box::new(PoolSlotExecutor {
          pools: Arc::downgrade(&self.manual),
          slot,
          dispatcher: Arc::clone(dispatcher),
          default: Arc::clone(default),
        }),
      },
      | None if mailbox.runs_on_calling_thread() => Box::new(dispatcher.on_calling_thread()),
      | None => return None,
    };
    Some(Arc::from(executor))
  }
}

impl TaskExecutor for PoolSlotExecutor {
  /// Hands the task over first, and asks for the slot only after a refusal,
  /// because an actor that stops takes the slot along at any moment.
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    let pools = self.pools.upgrade();
    let Some(pool) = pools.as_ref().and_then(|pools| pools.pool()) else {
      return self.default.execute(task);
    };
    match pool.execute_on(self.slot, self.dispatcher.invocation(task)) {
      | Ok(()) => {},
      | Err(refused) if pool.has_executor(self.slot) => {
        drop(refused);
        self.dispatcher.reject_twice();
      },
      | Err(left) => {
        let task = left.into_task();
        self.default.execute(Box::new(move || task.run()));
      },
    }
  }

  fn report_failure(&self, message: Option<&str>) {
    self.dispatcher.report_failure(message);
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    self.dispatcher.report_failure_with_cause(message, cause_type, cause);
  }

  fn report_task_failure(&self, message: Option<&str>, cause_type: &'static str, cause: Option<Box<dyn Any + Send>>) {
    self.dispatcher.report_task_failure(message, cause_type, cause);
  }

  fn detour(&self) -> Option<&Detour> {
    self.dispatcher.detour()
  }
}
