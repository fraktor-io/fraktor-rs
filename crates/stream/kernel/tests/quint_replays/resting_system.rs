// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An actor system on a clock that a test moves. The test goes on when the system has nothing left to
//! do, also when its dispatchers run on threads.

use std::{
  sync::{Arc, Condvar, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{configuration::SchedulerSettings, ActorSystem},
    scheduler::{LightArrayRevolverScheduler, Scheduler},
    setup::{ActorSystemSetup, ClockSetup, SchedulerSetup},
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use fraktor_stream_kernel::{
  async_time::ManualClock,
  kernel::{materializer::StreamMaterializer, stage_actor::StreamSupervisor},
};

use super::{drive::drive_until, started_supervisor::await_supervisor};

/// Counts the mailbox runs that thread pools have taken and not finished.
#[derive(Clone, Default)]
struct Runs(Arc<(Mutex<Count>, Condvar)>);

#[derive(Default)]
struct Count {
  taken: usize,
  finished: usize,
}

impl Runs {
  /// Waits until every run has finished, and returns how many there were.
  fn settled(&self) -> usize {
    let count = self.0 .0.lock().expect("runs");
    self.0 .1.wait_while(count, |count| count.finished < count.taken).expect("runs").taken
  }
}

/// Tells that a run has finished, also when it was dropped or has panicked.
struct Finished(Runs);

impl Drop for Finished {
  fn drop(&mut self) {
    self.0 .0 .0.lock().expect("runs").finished += 1;
    self.0 .0 .1.notify_all();
  }
}

struct CountedPool {
  pool: Box<dyn DispatcherExecutor>,
  runs: Runs,
}

impl DispatcherExecutor for CountedPool {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    self.runs.0 .0.lock().expect("runs").taken += 1;
    let finished = Finished(self.runs.clone());
    self.pool.execute(Runnable::new(move || {
      let _finished = finished;
      task.run();
    }))
  }

  fn shutdown(&self) {
    self.pool.shutdown();
  }
}

struct CountedPools {
  pools: Arc<dyn DispatcherExecutorFactory>,
  runs: Runs,
}

impl DispatcherExecutorFactory for CountedPools {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(CountedPool { pool: self.pools.create(name), runs: self.runs.clone() })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(CountedPool { pool: self.pools.create_pinned(name), runs: self.runs.clone() })
  }
}

pub(crate) struct RestingSystem {
  system: ActorSystem,
  pub(crate) materializer: StreamMaterializer,
  clock: Arc<ManualClock>,
  runs: Runs,
}

impl RestingSystem {
  /// All actors run on the thread of the test. With `std_dispatcher_prerequisites` the internal
  /// dispatcher would have a pool that nothing counts.
  pub(crate) fn on_this_thread() -> Self {
    Self::start(Runs::default(), ActorSystemSetup::empty())
  }

  /// The actors run on the thread pools of the default and the internal dispatcher.
  pub(crate) fn on_threads() -> Self {
    let (boundary, runs) = (ChannelBoundary::new(), Runs::default());
    let pools = [
      (DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().expect("default")),
      (INTERNAL_DISPATCHER_ID, boundary.internal_dispatcher_executor_factory().expect("internal")),
    ];
    let dispatchers = pools.into_iter().fold(Dispatchers::with_defaults(), |all, (id, pools)| {
      all.with_executor(id, Arc::new(CountedPools { pools, runs: runs.clone() }), Throughput::new(5))
    });
    Self::start(runs, ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers))
  }

  fn start(runs: Runs, setup: ActorSystemSetup) -> Self {
    let clock = Arc::new(ManualClock::new(Duration::from_secs(1)));
    // No thread runs a scheduler that comes from a setup, so a timer that has come due fires in
    // `rest` and not at some later tick.
    let time = clock.clone();
    let scheduler = SchedulerSetup::new(move |_, _, _| {
      Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(Duration::from_millis(10)), time.clone()))
        as Arc<dyn Scheduler>
    });
    let setup = setup.with_setup(scheduler).with_setup(ClockSetup::new(clock.clone()));
    let mut system = ActorSystem::with_setup("Resting", Arc::new(ChannelBoundary::new()), setup);
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    await_supervisor(&mut system, &materializer);
    let mut resting = Self { system, materializer, clock, runs };
    resting.rest();
    resting
  }

  /// Returns when nothing is left to do. Only the thread of the test gives the pools new work then.
  pub(crate) fn rest(&mut self) {
    loop {
      let before = self.runs.settled();
      self.system.run_until_idle();
      if self.runs.settled() == before {
        return;
      }
    }
  }

  pub(crate) fn advance(&mut self, by: Duration) {
    self.clock.advance(by);
    self.rest();
  }

  /// How many mailbox runs the thread pools have taken.
  pub(crate) fn pooled_runs(&self) -> usize {
    self.runs.settled()
  }
}

impl Drop for RestingSystem {
  fn drop(&mut self) {
    self.materializer.shutdown();
    drop(self.system.terminate());
    drive_until(&mut self.system, ActorSystem::is_terminated);
  }
}
