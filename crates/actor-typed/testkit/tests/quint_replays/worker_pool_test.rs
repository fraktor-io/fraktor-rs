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

//! What a gated `WorkerPool` does with a run that the pool below it refuses once.
//! The dispatcher then tries again with the same run (`Dispatcher.scala:153-166`).
//! Also what it does with a turn that no run has taken in time.

use std::{
  io, result,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::{Dispatchers, Throughput},
};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, behavior::Behaviors, props::Props};
use fraktor_testkit_typed::TestKitSettings;

use crate::{runs::Runs, worker_pool::WorkerPool};

const GUARDIAN: &str = "guardian-dispatcher";

/// A thread pool that refuses one task when it is told to.
struct RefusesOnce {
  pool: Arc<dyn DispatcherExecutorFactory>,
  refuses: Arc<AtomicBool>,
}

struct RefusingExecutor {
  executor: Box<dyn DispatcherExecutor>,
  refuses: Arc<AtomicBool>,
}

impl DispatcherExecutorFactory for RefusesOnce {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(RefusingExecutor { executor: self.pool.create(name), refuses: Arc::clone(&self.refuses) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(RefusingExecutor { executor: self.pool.create_pinned(name), refuses: Arc::clone(&self.refuses) })
  }
}

impl DispatcherExecutor for RefusingExecutor {
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    if self.refuses.swap(false, Ordering::AcqRel) {
      return Err(RejectedExecution::new(task).with_cause(Box::new(io::Error::other("no thread"))).into());
    }
    self.executor.execute(task)
  }

  fn shutdown(&self) {
    self.executor.shutdown();
  }
}

fn dilated(millis: u64) -> Duration {
  TestKitSettings::new().dilated(Duration::from_millis(millis))
}

#[test]
fn a_run_that_is_refused_once_takes_one_turn() {
  let limit = dilated(10_000);
  let refuses = Arc::<AtomicBool>::default();
  let below = RefusesOnce { pool: WorkerPool::thread_pool_factory(), refuses: Arc::clone(&refuses) };
  let guardian = WorkerPool::new_open(Arc::new(below));
  let dispatchers =
    Dispatchers::with_defaults().with_executor(GUARDIAN, Arc::new(guardian.clone()), Throughput::new(1));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let seen = Arc::<Mutex<Vec<i64>>>::default();
  let record = Arc::clone(&seen);
  let behavior = Behaviors::receive_message(move |number: i64| {
    record.lock().unwrap().push(number);
    Behaviors::same()
  });
  let props = Props::empty().with_dispatcher_from_config(GUARDIAN);
  let system =
    ActorSystem::with_setup_and_props(behavior, "RefusedRun", Arc::new(ChannelBoundary::new()), setup, props);
  assert!(guardian.wait_idle(limit), "the guardian settles after the start");
  guardian.close();

  refuses.store(true, Ordering::Release);
  system.tell(1);
  let is_refused = !refuses.load(Ordering::Acquire);
  let has_run = guardian.run_one(dilated(1_000));
  let is_idle = !guardian.has_pending();
  // Opens the gate before anything can fail, so that the drop of the system ends.
  guardian.open();

  assert!(is_refused, "the pool has refused the run");
  assert!(has_run, "one turn runs the refused run");
  assert_eq!(*seen.lock().unwrap(), [1]);
  assert!(is_idle, "the refused run counts once");
}

/// A turn that no run has taken in time does not wait for a later one.
#[test]
fn a_turn_that_was_not_taken_is_withdrawn() {
  let runs = Runs::default();
  let pool = WorkerPool::new_gated(Arc::new(runs.clone()));
  let executor = pool.create("held");
  assert!(executor.execute(Runnable::new(|| {})).is_ok());
  assert!(!pool.run_one(dilated(10)), "nobody runs what the pool below holds");

  let worker = thread::spawn(move || runs.run_next());
  let has_run = pool.wait_idle(dilated(50));
  pool.open();

  assert!(worker.join().unwrap(), "the worker has the held run");
  assert!(!has_run, "the late run waits for a turn of its own");
  assert!(!pool.has_pending());
}
