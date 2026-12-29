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

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::dispatch::pool::DispatcherPool;
use crate::kernel::executor::executor_value::SharedTables;
use crate::kernel::sync::Arc;

impl SharedTables {
  /// Returns the executor for the tasks `actor` schedules: its
  /// [dispatcher](Self::dispatcher_of), and the default task executor of the
  /// system when that is the default dispatcher. An actor whose dispatcher has no
  /// threads is driven by hand, as the default dispatcher is then.
  pub(crate) fn task_executor_of(&self, actor: &ActorRef) -> Arc<dyn TaskExecutor> {
    self.own_dispatcher_of(actor).unwrap_or_else(|| self.default_task_executor())
  }

  /// Returns the dispatcher `actor` runs on, as an execution context
  /// (`ActorContext.dispatcher`, `ActorCell.scala:177`).
  ///
  /// The default dispatcher is the execution context of the system: a task runs
  /// on the threads of that one, whichever thread brings it.
  pub(crate) fn dispatcher_of(&self, actor: &ActorRef) -> Arc<dyn TaskExecutor> {
    self.own_dispatcher_of(actor).unwrap_or_else(|| self.execution_context())
  }

  /// Returns the dispatcher of `actor`, or `None` for the default one.
  ///
  /// A calling-thread dispatcher runs a task on the thread that brings it
  /// (`CallingThreadDispatcher.scala:248`). A dispatcher with threads is held, so
  /// the task runs on it whenever it comes, also on a pinned one whose actor has
  /// stopped (`Dispatcher.scala:52-66, 103-118`).
  fn own_dispatcher_of(&self, actor: &ActorRef) -> Option<Arc<dyn TaskExecutor>> {
    let mailbox = actor.mailbox_endpoint()?;
    let default_slot = self.manual.pool().and_then(DispatcherPool::default_slot);
    let dispatcher = &self.dispatcher_execution_context;
    let executor: Box<dyn TaskExecutor> = match mailbox.pool_slot() {
      | Some(slot) if Some(slot) == default_slot => return None,
      | Some(_) => Box::new(dispatcher.on_dispatcher(mailbox.dispatcher()?)),
      | None if mailbox.runs_on_calling_thread() => {
        Box::new(dispatcher.on_calling_thread(mailbox.calling_thread_dispatcher()))
      },
      | None => return None,
    };
    Some(Arc::from(executor))
  }
}
