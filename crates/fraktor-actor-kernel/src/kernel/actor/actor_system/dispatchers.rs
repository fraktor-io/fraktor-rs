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

//! The entries of an actor system that look up its dispatchers.

use crate::kernel::actor::actor_system::actor_system_value::ActorSystem;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::ConfigurationException;
use crate::kernel::dispatch::{MessageDispatcher, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use crate::kernel::executor::Executor;
use crate::kernel::sync::Arc;
use fraktor_actor_kernel_domain::executor::PoolDrainDecision;

impl ActorSystem {
  /// Returns the default dispatcher of the system.
  ///
  /// Mirrors `ActorSystem.dispatcher` and `Dispatchers.defaultGlobalDispatcher`
  /// (`ActorSystem.scala:1005`, `Dispatchers.scala:139`).
  ///
  /// # Panics
  ///
  /// Panics when the default dispatcher's id is an alias that leads nowhere,
  /// as Pekko's `defaultGlobalDispatcher` throws `ConfigurationException`
  /// (`Dispatchers.scala:129`, `Dispatchers.scala:149`).
  pub fn dispatcher(&self) -> MessageDispatcher {
    self.lookup_dispatcher(DEFAULT_DISPATCHER_ID).unwrap_or_else(|error| panic!("{error}"))
  }

  /// Returns the internal dispatcher of the system.
  ///
  /// Mirrors `Dispatchers.internalDispatcher` (`Dispatchers.scala:136`).
  ///
  /// # Panics
  ///
  /// Panics when `pekko.actor.internal-dispatcher` is an alias that leads
  /// nowhere, as Pekko's `internalDispatcher` throws `ConfigurationException`.
  pub fn internal_dispatcher(&self) -> MessageDispatcher {
    self.lookup_dispatcher(INTERNAL_DISPATCHER_ID).unwrap_or_else(|error| panic!("{error}"))
  }

  /// Returns the dispatcher `id` names, following aliases.
  ///
  /// Mirrors `Dispatchers.lookup` (`Dispatchers.scala:149`).
  ///
  /// # Errors
  ///
  /// Returns a [`ConfigurationException`] when no dispatcher of the system
  /// has the id, or an alias leads nowhere.
  pub fn lookup_dispatcher(&self, id: &str) -> Result<MessageDispatcher, ConfigurationException> {
    Executor::lend(&self.executor, |executor| executor.lookup_dispatcher(id)).map_err(ConfigurationException::new)
  }

  /// Returns the execution context of the dispatcher `id` names, following
  /// aliases. A task handed to it runs on the dispatcher's executor and keeps
  /// the dispatcher from shutting its executor down until it ends; after a
  /// shutdown the dispatcher makes its executor again.
  ///
  /// Mirrors a `MessageDispatcher` that `Dispatchers.lookup` returns, used as
  /// an `ExecutionContext` (`AbstractDispatcher.scala:142, 208-218`). The
  /// default dispatcher's is [`execution_context`](Self::execution_context).
  /// A calling-thread dispatcher runs each task on the thread that hands it
  /// over, as `CallingThreadDispatcher.executeTask` does. A pinned dispatcher
  /// creates a fresh dedicated single-thread executor per lookup
  /// (`Dispatchers.scala:395-404`, `PinnedDispatcher.scala:30-43`) that shuts
  /// down after its `shutdown-timeout` once idle.
  ///
  /// # Errors
  ///
  /// Returns a [`ConfigurationException`] when no dispatcher of the system
  /// has the id, an alias leads nowhere, or the dispatcher has no executor to
  /// run tasks on.
  pub fn dispatcher_execution_context(&self, id: &str) -> Result<Arc<dyn TaskExecutor>, ConfigurationException> {
    Executor::lend(&self.executor, |executor| executor.execution_context_of(id)).map_err(ConfigurationException::new)
  }

  /// Returns the system's internal task executor for non-reentrant
  /// continuations such as `CoordinatedShutdown`.
  pub(crate) fn internal_task_executor(&self) -> Arc<dyn TaskExecutor> {
    self.executor.internal_task_executor()
  }

  /// Runs the executor with `run` until idle, draining queued internal tasks
  /// and publishing each unsubscriber debug event outside the system's permit.
  pub(super) fn drain_executor(&self, run: fn(&Executor)) {
    self.drain_executor_with_wait(run, false);
  }

  /// Drives termination on the calling context until the executor, queued
  /// internal tasks, and all in-flight pool worker tasks / deferred
  /// completions have settled (#2242).
  pub(super) fn drain_end_until_idle(&self) {
    self.drain_executor_with_wait(|executor| executor.run_end_until_idle(), true);
  }

  fn drain_executor_with_wait(&self, run: fn(&Executor), wait_for_workers: bool) {
    let drain = |executor: &Executor| {
      run(executor);
      executor.take_unsubscriber_debug()
    };
    let in_own_run = self.executor.has_own_active_run();
    loop {
      self.executor.drain_internal_tasks();
      let observed_epoch = self.executor.pool_drain_epoch();
      let mut pending = Executor::lend(&self.executor, drain);
      while let Some(publication) = pending {
        if !publication.publish(Some(&self.executor)) {
          self.executor.drain_internal_tasks();
          return;
        }
        pending = Executor::lend(&self.executor, drain);
      }
      if wait_for_workers && !in_own_run {
        match self.executor.pool_drain_decision(observed_epoch) {
          | PoolDrainDecision::DrainQueued | PoolDrainDecision::Redrive => continue,
          | PoolDrainDecision::WaitForWorkers => {
            self.executor.wait_for_pool_workers(observed_epoch);
            continue;
          },
          | PoolDrainDecision::Idle => return,
        }
      }
      if !self.executor.has_internal_tasks() {
        return;
      }
    }
  }
}
