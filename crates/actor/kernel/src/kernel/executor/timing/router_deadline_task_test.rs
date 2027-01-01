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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests of the task that each router deadline has on the scheduler
//! (#2409).

use core::time::Duration;
use std::boxed::Box;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use fraktor_actor_port::{
  Clock, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, WakeSignal, WakeSignalFactory,
};

use crate::kernel::actor::actor_system::coordinated_shutdown::settings::CoordinatedShutdownSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{report_that_leaves, ChannelBoundary, CondvarSignal, FailingReports, REPORT_OF_REFUSAL};

/// The threads of a dispatcher that get no turn in the test.
struct NoTurn;

impl DispatcherExecutor for NoTurn {
  fn execute(&self, _task: Runnable) -> Result<(), ExecutionFailure> {
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for NoTurn {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(NoTurn)
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(NoTurn)
  }
}

struct Signals;

impl WakeSignalFactory for Signals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

struct SetClock {
  mailbox: ChannelBoundary,
  now: Mutex<Duration>,
}

impl ShardBoundary for SetClock {
  fn monotonic_time(&self) -> Option<Duration> {
    Some(*self.now.lock().expect("lock the time"))
  }

  fn close(&self) {
    self.mailbox.close();
  }
}

impl Clock for SetClock {
  fn monotonic(&self) -> Duration {
    *self.now.lock().expect("lock the time")
  }
}

/// A system that only its caller drives, and the clock it goes by.
fn driven_by_hand(name: &str) -> (ActorSystem, Arc<SetClock>) {
  let clock = Arc::new(SetClock { mailbox: ChannelBoundary::new(), now: Mutex::new(Duration::from_secs(10)) });
  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
  (ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup), clock)
}

/// Each deadline has a task on the scheduler, also where no dispatcher has
/// threads (#2635). It expires with the drive that comes after it.
#[test]
fn a_deadline_of_a_system_driven_by_hand_is_a_task_of_the_scheduler() {
  let (mut system, clock) = driven_by_hand("RouterDeadlineByHand");
  system.run_until_idle();
  let tables = system.dead_letters().system_tables().expect("the tables of the system");
  let expired = Arc::new(AtomicU64::new(0));
  let within = Duration::from_secs(5);
  let expire = || {
    let count = Arc::clone(&expired);
    Box::new(move || {
      count.fetch_add(1, Ordering::SeqCst);
    })
  };
  let context = tables.default_task_executor();
  tables.arm_scatter_gather_timeout(within, expire()).expect("the deadline is set");
  tables.arm_router_deadline(within, Some(&context), expire()).expect("the deadline is set");
  let waiting = tables.inner.with(|state| state.scheduled_router_deadlines.len());
  assert_eq!(waiting, 2, "each deadline has a task on the scheduler");
  assert!(tables.scheduler.time_until_next_tick().is_some(), "the driver wakes for the deadlines");

  system.run_until_idle();
  assert_eq!(expired.load(Ordering::SeqCst), 0, "the deadlines have not come");
  *clock.now.lock().expect("lock the time") += within;
  assert!(system.await_envelope(Duration::ZERO), "a deadline that is due is work");
  system.run_until_idle();
  assert_eq!(expired.load(Ordering::SeqCst), 2);
}

/// `PromiseActorRef` takes a reply until the expiry runs
/// (`AskSupport.scala:615-630`), however late it is (#2635).
#[test]
fn a_reply_after_the_deadline_wins_until_the_system_is_driven() {
  let (mut system, clock) = driven_by_hand("LateReplyByHand");
  system.run_until_idle();
  let tables = system.dead_letters().system_tables().expect("the tables of the system");
  let expired = Arc::new(AtomicU64::new(0));
  let within = Duration::from_secs(5);
  let count = Arc::clone(&expired);
  let expire = Box::new(move || {
    count.fetch_add(1, Ordering::SeqCst);
  });
  let key = tables.arm_scatter_gather_timeout(within, expire).expect("the deadline is set");

  *clock.now.lock().expect("lock the time") += within + Duration::from_secs(1);
  assert!(tables.cancel_scatter_gather_timeout(key), "the reply wins");
  system.run_until_idle();
  assert_eq!(expired.load(Ordering::SeqCst), 0, "the deadline has ended");
}

/// An actor on threads can set a deadline while the system still starts, before
/// its scheduler has a thread. The task waits in the queue of the scheduler.
#[test]
fn a_deadline_set_before_the_scheduler_has_a_thread_comes_once_it_runs() {
  let boundary = Arc::new(SetClock { mailbox: ChannelBoundary::new(), now: Mutex::new(Duration::from_secs(10)) });
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(NoTurn), Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(Signals)))
    .with_setup(dispatchers)
    .with_setup(CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(Duration::from_millis(1)))
    .with_setup(LoggersSetup::defaults().with_loggers([LoggerSpec::standard_out_logger()].into()));
  // The boundary names no threads, so the start leaves the scheduler alone.
  let system = ActorSystem::with_setup("RouterDeadlineStart", Arc::clone(&boundary) as Arc<dyn ShardBoundary>, setup);
  let tables = system.dead_letters().system_tables().expect("the tables of the system");
  let expired = Arc::new(AtomicU64::new(0));
  let within = Duration::from_secs(5);
  let count = Arc::clone(&expired);
  let expire = Box::new(move || {
    count.fetch_add(1, Ordering::SeqCst);
  });
  tables.arm_scatter_gather_timeout(within, expire).expect("the deadline is set");

  tables.scheduler.fire_due_tasks(&|| {});
  assert_eq!(expired.load(Ordering::SeqCst), 0, "the deadline has not come");
  *boundary.now.lock().expect("lock the time") += within + Duration::from_secs(1);
  tables.scheduler.fire_due_tasks(&|| {});
  assert_eq!(expired.load(Ordering::SeqCst), 1);
}

/// `TaskHolder.executeTask` calls `reportFailure` for a context that refuses the task, and catches
/// nothing of it (`LightArrayRevolverScheduler.scala:403-414`). So the throw of the log handler
/// leaves the tick, and the next tick runs the deadline behind it.
#[test]
fn a_report_that_panics_for_a_refused_deadline_leaves_the_tick() {
  let (mut system, clock) = driven_by_hand("RefusedDeadlineByHand");
  system.run_until_idle();
  let tables = system.dead_letters().system_tables().expect("the tables of the system");
  let expired = Arc::new(AtomicU64::new(0));
  let within = Duration::from_secs(5);
  let expire = || {
    let count = Arc::clone(&expired);
    Box::new(move || {
      count.fetch_add(1, Ordering::SeqCst);
    })
  };
  let refusing = Arc::new(FailingReports::refusing());
  let context: Arc<dyn TaskExecutor> = Arc::from(Box::new(Arc::clone(&refusing)) as Box<dyn TaskExecutor>);
  tables.arm_router_deadline(within, Some(&context), expire()).expect("the deadline is set");
  tables.arm_scatter_gather_timeout(within, expire()).expect("the deadline is set");

  *clock.now.lock().expect("lock the time") += within;
  let left = report_that_leaves(|| {
    system.run_until_idle();
  });

  assert_eq!((left.as_str(), refusing.submissions()), (REPORT_OF_REFUSAL, 1));
  system.run_until_idle();
  assert_eq!(expired.load(Ordering::SeqCst), 1, "only the refused deadline is lost");
}
