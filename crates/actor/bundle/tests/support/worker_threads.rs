// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Worker threads that run the actors of a system, and tell when all of them are at rest.

use std::{
  result,
  sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// The number of tasks that wait or run. A task that sends a message ends after the run of the
/// receiver has been submitted, so 0 means that nothing is left to do.
#[derive(Default)]
struct Pending {
  tasks: Mutex<usize>,
  at_rest: Condvar,
}

impl Pending {
  // A failed assertion of an actor must not hide behind a poisoned lock.
  fn lock(&self) -> MutexGuard<'_, usize> {
    self.tasks.lock().unwrap_or_else(PoisonError::into_inner)
  }
}

/// Counts one task until it has run, or is dropped.
struct Counted(Arc<Pending>);

impl Counted {
  fn new(pending: &Arc<Pending>) -> Self {
    *pending.lock() += 1;
    Self(Arc::clone(pending))
  }
}

impl Drop for Counted {
  fn drop(&mut self) {
    let mut tasks = self.0.lock();
    *tasks -= 1;
    if *tasks == 0 {
      self.0.at_rest.notify_all();
    }
  }
}

/// The thread pools of [`ChannelBoundary`], whose tasks are counted. The dispatchers alone hand them
/// work.
#[derive(Clone)]
pub struct WorkerThreads {
  pending: Arc<Pending>,
  factory: Arc<dyn DispatcherExecutorFactory>,
}

impl WorkerThreads {
  pub fn new() -> Self {
    let factory = ChannelBoundary::new().blocking_io_dispatcher_executor_factory().expect("the boundary has pools");
    Self { pending: Arc::default(), factory }
  }

  /// Lets every actor of a system with `setup` run on these threads.
  pub fn run(&self, setup: ActorSystemSetup) -> ActorSystemSetup {
    let dispatchers = [DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID]
      .into_iter()
      .fold(Dispatchers::with_defaults(), |dispatchers, id| {
        dispatchers.with_executor(id, Arc::new(self.clone()), Throughput::new(5))
      });
    setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
  }

  /// How long the threads may take for something that has to happen.
  pub fn limit() -> Duration {
    TestTimeFactor::from_env().dilated(Duration::from_secs(10))
  }

  /// Waits until no task waits or runs. Fails when that does not come within the limit.
  pub fn wait_for_rest(&self) {
    let waited = self.pending.at_rest.wait_timeout_while(self.pending.lock(), Self::limit(), |tasks| *tasks > 0);
    let (tasks, _) = waited.unwrap_or_else(PoisonError::into_inner);
    let left = *tasks;
    drop(tasks);
    assert_eq!(left, 0, "the worker threads come to rest");
  }

  fn counted(&self, executor: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    Box::new(CountedExecutor { pending: Arc::clone(&self.pending), executor })
  }
}

impl DispatcherExecutorFactory for WorkerThreads {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.counted(self.factory.create(name))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.counted(self.factory.create_pinned(name))
  }
}

struct CountedExecutor {
  pending: Arc<Pending>,
  executor: Box<dyn DispatcherExecutor>,
}

impl DispatcherExecutor for CountedExecutor {
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    let counted = Counted::new(&self.pending);
    self.executor.execute(Runnable::new(move || {
      task.run();
      drop(counted);
    }))
  }

  fn is_at_full_throttle(&self) -> bool {
    self.executor.is_at_full_throttle()
  }

  fn shutdown(&self) {
    self.executor.shutdown();
  }
}
