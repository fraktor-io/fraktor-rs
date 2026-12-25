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
  DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable, WakeSignal, WakeSignalFactory,
};

use crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{ChannelBoundary, CondvarSignal};

/// The threads of a dispatcher that get no turn in the test.
struct NoTurn;

impl DispatcherExecutor for NoTurn {
  fn execute(&self, _task: Runnable) -> Result<(), RejectedExecution> {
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

  fn post(&self, envelope: Envelope) {
    self.mailbox.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.mailbox.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.mailbox.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.mailbox.has_pending()
  }

  fn close(&self) {
    self.mailbox.close();
  }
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
