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

//! Makes the Tokio executor of each dispatcher that asks.

use core::num::{NonZeroU32, NonZeroUsize};
use std::thread;

use fraktor_actor_kernel_domain::executor::{DefaultDispatcherDecision, WorkerCountDecision, WorkerCountInput};
use fraktor_actor_port::{executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory};
use tokio::runtime::Handle;

use super::tokio_dispatcher_executor::TokioDispatcherExecutor;

#[cfg(test)]
#[path = "tokio_dispatcher_executor_factory_test.rs"]
mod tests;

const DEFAULT_RUNS_PER_YIELD: NonZeroU32 = NonZeroU32::new(32).expect("32 is not zero");

/// Makes executors that run mailboxes on a Tokio runtime without a Tokio task
/// for each run.
///
/// Every executor has a fixed number of long-lived tasks, its workers, which
/// share one queue. The factory plays the part of Pekko's
/// `ExecutorServiceConfigurator` (`AbstractDispatcher.scala:389-394`).
///
/// - An executor has as many workers as the runtime has worker threads, unless
///   [`with_workers`](Self::with_workers) says otherwise. The settings of a
///   dispatcher can lower that number.
/// - A worker lets the other tasks of the runtime go first after 32 runs of
///   mailboxes. [`with_runs_per_yield`](Self::with_runs_per_yield) changes that.
///   How many messages one run handles is the `throughput` of the dispatcher.
/// - A pinned dispatcher gets a thread of its own, as in Pekko
///   (`PinnedDispatcher.scala:39-41`). Its actor can use the runtime, and does
///   not take a worker thread away from it.
///
/// An actor that blocks takes a worker thread of the runtime with it. The other
/// workers go on while the runtime has a free thread for them. Tokio may leave
/// such a thread asleep, so an executor on a runtime with several threads has one
/// more thread of its own. It sleeps while no task waits, and wakes the runtime
/// for a task that has waited for some milliseconds.
///
/// When the runtime ends, the executors on its threads drop the tasks that wait
/// and refuse new ones. The executor of a pinned dispatcher goes on, on its own
/// thread, until it is shut down or dropped.
#[derive(Clone, Debug)]
pub struct TokioDispatcherExecutorFactory {
  handle: Handle,
  workers: NonZeroUsize,
  runs_per_yield: NonZeroU32,
}

impl TokioDispatcherExecutorFactory {
  /// A factory of executors on the runtime named by `handle`.
  #[must_use]
  pub fn new(handle: &Handle) -> Self {
    Self {
      handle: handle.clone(),
      workers: NonZeroUsize::new(handle.metrics().num_workers()).unwrap_or(NonZeroUsize::MIN),
      runs_per_yield: DEFAULT_RUNS_PER_YIELD,
    }
  }

  /// A factory for the default dispatcher of a system that the runtime named by
  /// `handle` hosts.
  ///
  /// It is `None` when the runtime has no more than one worker thread. An actor
  /// that blocks would then take that thread away from the application, so the
  /// host drives the actors on other threads.
  #[must_use]
  pub fn for_default_dispatcher(handle: &Handle) -> Option<Self> {
    match DefaultDispatcherDecision::decide(handle.metrics().num_workers()) {
      | DefaultDispatcherDecision::RunOnWorkers => Some(Self::new(handle)),
      | DefaultDispatcherDecision::DriveOnBlockingThreads => None,
    }
  }

  /// Gives each executor `workers` workers.
  #[must_use]
  pub const fn with_workers(mut self, workers: NonZeroUsize) -> Self {
    self.workers = workers;
    self
  }

  /// Lets a worker run up to `runs` mailboxes before the other tasks of the
  /// runtime go first. A smaller number is fairer to them, and a larger one makes
  /// the actors faster.
  #[must_use]
  pub const fn with_runs_per_yield(mut self, runs: NonZeroU32) -> Self {
    self.runs_per_yield = runs;
    self
  }

  /// The workers of an executor with `settings`.
  fn workers_for(&self, settings: &ExecutorSettings) -> NonZeroUsize {
    let decision = WorkerCountDecision::decide(WorkerCountInput {
      limit: self.workers.get(),
      parallelism: settings.resolve_parallelism(scaled).map(NonZeroUsize::get),
      core_pool_size: settings.resolve_core_pool_size(scaled),
      max_pool_size: settings.resolve_max_pool_size(scaled),
    });
    match decision {
      | WorkerCountDecision::Start(workers) => NonZeroUsize::new(workers),
      | WorkerCountDecision::Refuse => None,
    }
    .expect("a pool of Tokio workers cannot have a maximum size of 0")
  }
}

impl DispatcherExecutorFactory for TokioDispatcherExecutorFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(TokioDispatcherExecutor::on_tasks(&self.handle, self.workers, self.runs_per_yield))
  }

  /// # Panics
  ///
  /// Panics when `settings` ask for a pool of at most 0 threads, which Pekko's
  /// executor refuses too when it is made.
  fn create_with_settings(&self, _name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    Box::new(TokioDispatcherExecutor::on_tasks(&self.handle, self.workers_for(settings), self.runs_per_yield))
  }

  /// # Panics
  ///
  /// Panics when `name` contains a NUL byte, which a thread's name cannot hold.
  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(TokioDispatcherExecutor::on_thread(&self.handle, name, self.runs_per_yield))
  }

  /// Never, so that a pinned dispatcher whose settings this factory does not apply
  /// publishes Pekko's warning (`Dispatchers.scala:383-393`).
  fn makes_thread_pool(&self, _settings: &ExecutorSettings) -> bool {
    false
  }
}

/// `ThreadPoolConfig.scaledPoolSize` (`ThreadPoolBuilder.scala`). A float that
/// does not fit saturates, as Scala's `toInt` does.
fn scaled(floor: usize, multiplier: f64, ceiling: usize) -> usize {
  let processors = thread::available_parallelism().map_or(1, NonZeroUsize::get);
  ((processors as f64 * multiplier).ceil() as usize).max(floor).min(ceiling)
}
