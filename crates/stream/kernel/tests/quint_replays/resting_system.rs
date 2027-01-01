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
  future::Future,
  pin::pin,
  sync::{atomic::Ordering, Arc, Condvar, Mutex},
  task::{Context, Wake, Waker},
  thread::{self, Thread},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
#[cfg(feature = "blocking-api")]
use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, Props};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{configuration::SchedulerSettings, ActorSystem},
    logging::{LogClass, LogPublisher},
    scheduler::{Cancellable, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
    setup::{ActorSystemSetup, ClockSetup, SchedulerSetup},
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::{
  scheduler::{SchedulerTick, TickOutcome},
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable,
};
use fraktor_stream_kernel::kernel::{
  async_time::ManualClock, materializer::StreamMaterializer, stage_actor::StreamSupervisor,
};

use super::{
  drive::{dilated, drive_until},
  log_records::LogRecords,
  started_supervisor::{await_supervisor, run_empty_island},
};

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
    let limit = dilated(Duration::from_secs(10));
    let running = |count: &mut Count| count.finished < count.taken;
    let (count, waited) = self.0 .1.wait_timeout_while(count, limit, running).expect("runs");
    assert!(!waited.timed_out(), "{} of {} runs do not finish", count.taken - count.finished, count.taken);
    count.taken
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
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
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

/// Wakes the thread that waits for a future.
struct Unpark(Thread);

impl Wake for Unpark {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }
}

/// Sleeps until other threads have completed `future`, and returns whether they did so in time.
fn completes_elsewhere(future: impl Future) -> bool {
  let mut future = pin!(future);
  let waker = Waker::from(Arc::new(Unpark(thread::current())));
  let deadline = Instant::now() + dilated(Duration::from_secs(10));
  while future.as_mut().poll(&mut Context::from_waker(&waker)).is_pending() {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
      return false;
    }
    thread::park_timeout(left);
  }
  true
}

/// A wheel that only the test steps. With `DispatcherPrerequisites` the system would give the bare
/// wheel a thread, and a timer that has come due would fire at some later tick of that thread (#3044).
struct SteppedByTest(Arc<LightArrayRevolverScheduler>);

impl Scheduler for SteppedByTest {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.0.schedule_once(delay, task, executor)
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.0.schedule_with_fixed_delay(initial_delay, delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.0.schedule_at_fixed_rate(initial_delay, interval, task, executor)
  }

  fn max_frequency(&self) -> f64 {
    self.0.max_frequency()
  }
}

pub(crate) struct RestingSystem {
  system: ActorSystem,
  /// The wheel that the test steps. Without threads a drive of the system steps it.
  stepped: Option<Arc<LightArrayRevolverScheduler>>,
  pub(crate) materializer: StreamMaterializer,
  clock: Arc<ManualClock>,
  runs: Runs,
}

impl RestingSystem {
  /// All actors run on the thread of the test. With `std_dispatcher_prerequisites` the internal
  /// dispatcher would have a pool that nothing counts.
  pub(crate) fn on_this_thread() -> Self {
    Self::start(Runs::default(), ActorSystemSetup::empty(), false)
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
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    Self::start(runs, setup, true)
  }

  fn start(runs: Runs, setup: ActorSystemSetup, threads: bool) -> Self {
    let clock = Arc::new(ManualClock::new(Duration::from_secs(1)));
    let settings = SchedulerSettings::new(Duration::from_millis(10));
    let wheel = Arc::new(LightArrayRevolverScheduler::new(settings, clock.clone()));
    let stepped = threads.then(|| wheel.clone());
    let scheduler = SchedulerSetup::new(move |_, _, _| -> Arc<dyn Scheduler> {
      if threads {
        Arc::new(SteppedByTest(wheel.clone()))
      } else {
        wheel.clone()
      }
    });
    let setup = setup.with_setup(scheduler).with_setup(ClockSetup::new(clock.clone()));
    let system = ActorSystem::with_setup("Resting", Arc::new(ChannelBoundary::new()), setup);
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let mut resting = Self { system, stepped, materializer, clock, runs };
    if threads {
      let started = run_empty_island(&resting.materializer);
      resting.rest();
      assert!(started.load(Ordering::SeqCst), "the pools start the stream supervisor");
    } else {
      await_supervisor(&mut resting.system, &resting.materializer);
      resting.rest();
    }
    resting
  }

  /// Returns when nothing is left to do. Only the thread of the test gives the pools new work then. On
  /// threads it steps the wheel and waits, and the pools alone run the actors.
  pub(crate) fn rest(&mut self) {
    loop {
      let before = self.runs.settled();
      match &self.stepped {
        | Some(wheel) => while matches!(SchedulerTick::next_tick(&**wheel), TickOutcome::Advanced) {},
        | None => self.system.run_until_idle(),
      }
      if self.runs.settled() == before {
        return;
      }
    }
  }

  /// What the system logs from now on.
  pub(crate) fn log_records(&mut self) -> LogRecords {
    LogRecords::attach(&mut self.system)
  }

  #[cfg(feature = "blocking-api")]
  pub(crate) fn actor_of(&mut self, props: Props) -> ActorRef {
    self.system.actor_of(props)
  }

  /// The logger of a user, whose events have the source `source`.
  pub(crate) fn logger(&self, source: &str) -> LogPublisher {
    LogPublisher::new(&self.system.event_stream(), source, LogClass::new(0))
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

/// On threads the pools alone end the system, as they alone run its actors.
impl Drop for RestingSystem {
  fn drop(&mut self) {
    self.materializer.shutdown();
    let end = self.system.terminate();
    if self.stepped.is_none() {
      drive_until(&mut self.system, ActorSystem::is_terminated);
    } else if !completes_elsewhere(end) && !thread::panicking() {
      panic!("the pools do not end the system");
    }
  }
}
