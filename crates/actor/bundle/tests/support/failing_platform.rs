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

//! The platform of a system in which something fails: who runs its tasks, and what is left of a
//! panic that it catches (#3991).

use std::mem;
use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_actor_port::thread::ThreadSpawner;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, WakeSignal};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// Who runs the tasks of a system.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Host {
  /// The test, which calls each of them in its own thread and in one order.
  Test,
  /// The threads of the dispatchers, while the test waits for what comes of it.
  Threads,
}

const LIMIT: Duration = Duration::from_secs(30);
const THREADS: NonZeroUsize = NonZeroUsize::new(4).expect("four threads");

/// How many tasks somebody has handed to a pool that have not come to their end.
#[derive(Clone, Default)]
pub struct OpenTasks(Arc<(Mutex<usize>, Condvar)>);

impl OpenTasks {
  fn change(&self, change: impl FnOnce(&mut usize)) {
    change(&mut self.0 .0.lock().expect("no panic holds the count"));
    self.0 .1.notify_all();
  }

  /// Waits until every task has come to its end. A task that hands on another one ends behind it.
  pub fn wait_for_end(&self) {
    let limit = TestTimeFactor::from_env().dilated(LIMIT);
    let open = self.0 .0.lock().expect("no panic holds the count");
    let (open, _) = self.0 .1.wait_timeout_while(open, limit, |open| *open > 0).expect("no panic holds the count");
    assert_eq!(*open, 0, "a task hangs");
  }

  /// Counts `task` until it has run, or is dropped without that.
  fn count(&self, task: Runnable) -> Runnable {
    struct Open(OpenTasks);

    impl Drop for Open {
      fn drop(&mut self) {
        self.0.change(|open| *open -= 1);
      }
    }

    self.change(|open| *open += 1);
    let open = Open(self.clone());
    Runnable::new(move || {
      let _open = open;
      task.run();
    })
  }
}

/// Waits for something that no task of a pool does.
pub fn wait_until(is_there: impl Fn() -> bool) {
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(LIMIT);
  while !is_there() {
    assert!(Instant::now() < deadline, "what the test waits for does not come");
    thread::yield_now();
  }
}

/// The fork-join pools of a dispatcher, whose tasks are counted.
#[derive(Clone)]
pub struct CountedPools(pub OpenTasks);

struct CountedPool {
  tasks: OpenTasks,
  pool: Box<dyn DispatcherExecutor>,
}

impl DispatcherExecutor for CountedPool {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.pool.execute(self.tasks.count(task))
  }

  fn shutdown(&self) {
    self.pool.shutdown();
  }
}

impl DispatcherExecutorFactory for CountedPools {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(CountedPool { tasks: self.0.clone(), pool: ForkJoinExecutorFactory::new(THREADS).create(name) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Catches what a panic throws, and keeps only its name.
struct ForgetfulCatcher(Arc<dyn FailureCatcher>);

impl FailureCatcher for ForgetfulCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    match self.0.run(body) {
      | RunOutcome::Failed { message, cause_type, payload } => {
        // The value is one of the user, and may panic as it goes.
        if let Err(thrown) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
          mem::forget(thrown);
        }
        RunOutcome::Failed { message, cause_type, payload: None }
      },
      | completed => completed,
    }
  }
}

/// The boundary of the standard library on a chosen host.
pub struct Platform {
  base: ChannelBoundary,
  keeps_values: bool,
  /// The pools of the default dispatcher, unless the test runs its tasks.
  pools: Option<CountedPools>,
}

impl Platform {
  pub fn new(pools: Option<CountedPools>, keeps_values: bool) -> Self {
    Self { base: ChannelBoundary::new(), keeps_values, pools }
  }
}

impl ShardBoundary for Platform {
  fn monotonic_time(&self) -> Option<Duration> {
    self.base.monotonic_time()
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    let catcher = self.base.failure_catcher()?;
    Some(if self.keeps_values { catcher } else { Arc::new(ForgetfulCatcher(catcher)) })
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    self.base.thread_spawner()
  }

  fn default_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    match &self.pools {
      | Some(pools) => Some(Arc::new(pools.clone())),
      | None => self.base.default_dispatcher_executor_factory(),
    }
  }

  fn runs_default_dispatcher(&self) -> bool {
    self.pools.is_some()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.base.wake_signal()
  }

  fn close(&self) {
    self.base.close();
  }
}
