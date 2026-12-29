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

use core::{
  fmt,
  num::{NonZeroU32, NonZeroUsize},
};
use std::{sync::Arc, thread};

use fraktor_actor_domain::executor::{DefaultDispatcherDecision, WorkerCountDecision, WorkerCountInput};
use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  thread::ThreadNumbers,
  DispatcherExecutor, DispatcherExecutorFactory,
};
use tokio::runtime::Handle;

use super::{thread_starter::ThreadStarter, tokio_dispatcher_executor::TokioDispatcherExecutor};

#[cfg(test)]
#[path = "tokio_dispatcher_executor_factory_test.rs"]
mod tests;

const DEFAULT_RUNS_PER_YIELD: NonZeroU32 = NonZeroU32::new(32).expect("32 is not zero");

/// Makes executors that run mailboxes on a Tokio runtime without a Tokio task
/// for each run.
///
/// Every executor has a fixed number of long-lived workers, which share one queue:
/// tasks of the runtime, or, from [`for_default_dispatcher`](Self::for_default_dispatcher)
/// on a runtime with one worker thread, threads that have entered it. The factory plays the part of Pekko's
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
/// When the runtime ends before an executor is shut down or dropped, one new thread
/// takes the place of its workers. It runs the tasks that wait and later ones, and
/// ends with the executor. Only when the system has no thread for that, the executor
/// drops the tasks that wait and refuses new ones. The executor of a pinned
/// dispatcher goes on, on its own thread.
#[derive(Clone)]
pub struct TokioDispatcherExecutorFactory {
  handle: Handle,
  place: DefaultDispatcherDecision,
  workers: NonZeroUsize,
  runs_per_yield: NonZeroU32,
  /// The counter of the system for the numbers of its threads.
  numbers: Option<Arc<dyn ThreadNumbers>>,
}

impl TokioDispatcherExecutorFactory {
  /// A factory of executors whose workers are tasks of the runtime named by `handle`.
  #[must_use]
  pub fn new(handle: &Handle) -> Self {
    let workers = NonZeroUsize::new(handle.metrics().num_workers()).unwrap_or(NonZeroUsize::MIN);
    Self::at(DefaultDispatcherDecision::RunOnWorkers, handle, workers)
  }

  /// A factory for the default dispatcher of a system that the runtime named by
  /// `handle` hosts.
  ///
  /// On a runtime with several worker threads it is the one of [`new`](Self::new).
  /// An actor that blocks would take the only worker thread of any other runtime
  /// away from the application. There each executor has threads of its own, as many
  /// as Pekko's default dispatcher: one for each processor, but at least 8 and at
  /// most 64 (`reference.conf:476-486`). The settings of a dispatcher can ask for
  /// fewer and for more. The actors on them can use the runtime.
  #[must_use]
  pub fn for_default_dispatcher(handle: &Handle) -> Self {
    match DefaultDispatcherDecision::decide(handle.metrics().num_workers()) {
      | DefaultDispatcherDecision::RunOnWorkers => Self::new(handle),
      | place @ DefaultDispatcherDecision::RunOnEnteredThreads => {
        let defaults = ExecutorSettings::empty().with_executor(ExecutorKind::ForkJoin);
        Self::at(place, handle, defaults.resolve_parallelism(scaled).unwrap_or(NonZeroUsize::MIN))
      },
    }
  }

  fn at(place: DefaultDispatcherDecision, handle: &Handle, workers: NonZeroUsize) -> Self {
    Self { handle: handle.clone(), place, workers, runs_per_yield: DEFAULT_RUNS_PER_YIELD, numbers: None }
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
  ///
  /// Workers that are tasks share the threads of the runtime, so the settings get
  /// no more than there are.
  fn workers_for(&self, settings: &ExecutorSettings) -> NonZeroUsize {
    let decision = WorkerCountDecision::decide(WorkerCountInput {
      limit: match self.place {
        | DefaultDispatcherDecision::RunOnWorkers => self.workers.get(),
        | DefaultDispatcherDecision::RunOnEnteredThreads => usize::MAX,
      },
      own_size: self.workers.get(),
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

  fn threads(&self, name: &str) -> ThreadStarter {
    ThreadStarter::new(&self.handle, name, self.numbers.as_ref(), self.runs_per_yield)
  }

  fn executor(&self, name: &str, workers: NonZeroUsize) -> Box<dyn DispatcherExecutor> {
    let threads = self.threads(name);
    Box::new(match self.place {
      | DefaultDispatcherDecision::RunOnWorkers => TokioDispatcherExecutor::on_tasks(threads, workers),
      | DefaultDispatcherDecision::RunOnEnteredThreads => TokioDispatcherExecutor::on_threads(threads, workers),
    })
  }
}

impl fmt::Debug for TokioDispatcherExecutorFactory {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let on_threads = matches!(self.place, DefaultDispatcherDecision::RunOnEnteredThreads);
    formatter
      .debug_struct("TokioDispatcherExecutorFactory")
      .field("on_threads", &on_threads)
      .field("workers", &self.workers)
      .field("runs_per_yield", &self.runs_per_yield)
      .finish_non_exhaustive()
  }
}

impl DispatcherExecutorFactory for TokioDispatcherExecutorFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.executor(name, self.workers)
  }

  /// # Panics
  ///
  /// Panics when `settings` ask for a pool of at most 0 threads, which Pekko's
  /// executor refuses too when it is made.
  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.executor(name, self.workers_for(settings))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(TokioDispatcherExecutor::on_thread(&self.threads(name)))
  }

  /// Never, so that a pinned dispatcher whose settings this factory does not apply
  /// publishes Pekko's warning (`Dispatchers.scala:383-393`).
  fn makes_thread_pool(&self, _settings: &ExecutorSettings) -> bool {
    false
  }

  fn numbered_by(&self, numbers: Box<dyn ThreadNumbers>) -> Option<Box<dyn DispatcherExecutorFactory>> {
    Some(Box::new(Self { numbers: Some(Arc::from(numbers)), ..self.clone() }))
  }
}

/// `ThreadPoolConfig.scaledPoolSize` (`ThreadPoolBuilder.scala`). A float that
/// does not fit saturates, as Scala's `toInt` does.
fn scaled(floor: usize, multiplier: f64, ceiling: usize) -> usize {
  let processors = thread::available_parallelism().map_or(1, NonZeroUsize::get);
  ((processors as f64 * multiplier).ceil() as usize).max(floor).min(ceiling)
}
