// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Worker threads that run the actors of a path, and tell when all of them are at rest.

use std::{
  result,
  sync::{Arc, Condvar, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use fraktor_testkit_typed::ManualTime;

/// The number of tasks that wait or run. A task that sends a message counts until the run of the
/// receiver counts too, so 0 means that nothing is left to do.
#[derive(Default)]
struct Pending {
  tasks: Mutex<usize>,
  at_rest: Condvar,
}

/// Counts one task until it has run, or is dropped.
struct Counted(Arc<Pending>);

impl Counted {
  fn new(pending: &Arc<Pending>) -> Self {
    *pending.tasks.lock().expect("pending tasks") += 1;
    Self(Arc::clone(pending))
  }
}

impl Drop for Counted {
  fn drop(&mut self) {
    let mut tasks = self.0.tasks.lock().expect("pending tasks");
    *tasks -= 1;
    if *tasks == 0 {
      self.0.at_rest.notify_all();
    }
  }
}

#[derive(Clone)]
pub(super) struct Threads {
  pending: Arc<Pending>,
  factory: Arc<dyn DispatcherExecutorFactory>,
}

impl Threads {
  pub(super) fn new() -> Self {
    let factory = ChannelBoundary::new().blocking_io_dispatcher_executor_factory().expect("a thread pool");
    Self { pending: Arc::default(), factory }
  }

  /// The setup of a system whose dispatchers use these threads, and whose timers fire only when
  /// `ManualTime` moves.
  pub(super) fn setup(&self) -> ActorSystemSetup {
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(self.clone()), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(self.clone()), Throughput::new(5));
    ManualTime::config().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
  }

  /// Waits until the actors have nothing left to do. Runs none of them.
  pub(super) fn wait_for_rest(&self, limit: Duration) {
    let tasks = self.pending.tasks.lock().expect("pending tasks");
    let (tasks, _) = self.pending.at_rest.wait_timeout_while(tasks, limit, |tasks| *tasks > 0).expect("pending tasks");
    assert_eq!(*tasks, 0, "tasks that still wait or run after {limit:?}");
  }

  fn count(&self, executor: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    Box::new(CountingExecutor { pending: Arc::clone(&self.pending), executor })
  }
}

impl DispatcherExecutorFactory for Threads {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.count(self.factory.create(name))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.count(self.factory.create_pinned(name))
  }
}

struct CountingExecutor {
  pending: Arc<Pending>,
  executor: Box<dyn DispatcherExecutor>,
}

impl DispatcherExecutor for CountingExecutor {
  fn execute(&self, task: Runnable) -> result::Result<(), RejectedExecution> {
    let counted = Counted::new(&self.pending);
    self.executor.execute(Runnable::new(move || {
      task.run();
      drop(counted);
    }))
  }

  fn shutdown(&self) {
    self.executor.shutdown();
  }
}
