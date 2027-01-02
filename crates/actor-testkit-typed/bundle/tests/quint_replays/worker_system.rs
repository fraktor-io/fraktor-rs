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

//! A typed system that runs on its own threads, for replays that never drive it.
//!
//! Every actor runs on the threads of one open [`WorkerPool`], and the scheduler
//! of the standard boundary fires the timers. The pool counts what it has been
//! given, so a replay waits until the system rests and not for a fixed time.

use std::{io, sync::Arc, time::Duration};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
};
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, behavior::Behavior};
use fraktor_testkit_typed::TestKitSettings;
use quint_connect::Result;

use crate::worker_pool::WorkerPool;

pub(crate) struct WorkerSystem<T: Send + 'static> {
  pool: WorkerPool,
  system: ActorSystem<T>,
}

impl<T: Send + 'static> WorkerSystem<T> {
  /// Starts a system named `name` and waits until it rests. `guardian` gets the
  /// pool, with which a behavior holds its own run ([`WorkerPool::hold_run`]).
  pub(crate) fn start(name: &str, guardian: impl FnOnce(&WorkerPool) -> Behavior<T>) -> Self {
    Self::start_with(name, ActorSystemSetup::empty(), guardian)
  }

  /// Starts a system as [`start`](Self::start) does, with the settings of `setup` as well.
  pub(crate) fn start_with(
    name: &str,
    setup: ActorSystemSetup,
    guardian: impl FnOnce(&WorkerPool) -> Behavior<T>,
  ) -> Self {
    let pool = WorkerPool::new_open(WorkerPool::thread_pool_factory());
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5));
    // The test harness captures no output of the workers, and a replay fails thousands of actors.
    let silent = LoggingSettings::defaults().with_log_level(LogLevel::Off).with_stdout_log_level(LogLevel::Off);
    let setup = setup.with_setup(std_dispatcher_prerequisites());
    let setup = setup.with_setup(silent).with_setup(dispatchers);
    let system = ActorSystem::with_setup(guardian(&pool), name, Arc::new(ChannelBoundary::new()), setup);
    let started = Self { pool, system };
    started.wait_for_rest().expect("the system rests after its start");
    started
  }

  /// How long a replay waits for something that has to happen.
  pub(crate) fn limit() -> Duration {
    TestKitSettings::new().dilated(Duration::from_secs(10))
  }

  pub(crate) fn system(&self) -> &ActorSystem<T> {
    &self.system
  }

  /// Waits until the pool has nothing left to run but the runs that are held.
  ///
  /// A timer that has yet to fire is no run: wait for what it does first.
  pub(crate) fn wait_for_rest(&self) -> Result {
    if self.pool.wait_rest(Self::limit()) {
      return Ok(());
    }
    Err(io::Error::other("the workers did not come to rest").into())
  }

  /// Lets the held run go on.
  pub(crate) fn release_held_run(&self) -> Result {
    if self.pool.release_held_run() {
      return Ok(());
    }
    Err(io::Error::other("no run is held").into())
  }
}

impl<T: Send + 'static> Drop for WorkerSystem<T> {
  fn drop(&mut self) {
    self.pool.end_holds();
    drop(self.system.terminate().try_await_result(Self::limit()));
  }
}
