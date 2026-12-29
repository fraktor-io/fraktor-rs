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

//! The order of typed timers that come at the same time (#2493).
//!
//! In Pekko v2.0.0 they send on the thread of the scheduler:
//! `TimerSchedulerImpl.startTimer` passes `ExecutionContext.parasitic`
//! (`actor/typed/internal/TimerSchedulerImpl.scala:124-134`). So the messages
//! are in the mailbox in the order of the timers, which the threads of a
//! dispatcher would not keep. The case is not counted in the ledger.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, ThreadId};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};
use fraktor_actor_typed_kernel::timer::TimerScheduler;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use crate::support;

const DELAY: Duration = Duration::from_millis(300);
const LIMIT: Duration = Duration::from_secs(5);

fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

/// Runs each task on a thread of its own. The first one that the thread of
/// the scheduler hands over starts late, as it may on any pool of threads.
#[derive(Clone, Default)]
struct LateFirst {
  timer_thread: Arc<OnceLock<ThreadId>>,
  handed: Arc<AtomicBool>,
}

impl DispatcherExecutor for LateFirst {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let by_timer = self.timer_thread.get() == Some(&thread::current().id());
    let late = by_timer && !self.handed.swap(true, Ordering::SeqCst);
    drop(thread::spawn(move || {
      if late {
        thread::sleep(dilated(DELAY));
      }
      task.run();
    }));
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for LateFirst {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Runs `guardian` and returns the first two messages that it reports.
fn first_two(name: &str, guardian: Behavior<&'static str>, reported: &Receiver<&'static str>) -> [&'static str; 2] {
  let executor = LateFirst::default();
  let timer_thread = Arc::clone(&executor.timer_thread);
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(executor), Throughput::new(5));
  let system = ActorSystem::with_setup(guardian, name, Arc::new(ChannelBoundary::new()), support::setup(dispatchers));
  let find = Arc::new(FnSchedulerTask::new(move || {
    timer_thread.get_or_init(|| thread::current().id());
  }));
  let scheduler = system.classic().scheduler();
  let inline = Arc::new(InlineTaskExecutor::new());
  drop(scheduler.schedule_once(Duration::from_millis(1), find, inline).expect("the scheduler runs"));
  [(); 2].map(|()| reported.recv_timeout(dilated(LIMIT)).expect("both messages come"))
}

#[test]
fn typed_timers_of_the_same_time_send_in_order() {
  let (reports, reported) = channel();
  let reports = Arc::new(Mutex::new(reports));
  let guardian = Behaviors::with_timers(move |timers: TimerScheduler<&'static str>| {
    timers.start_single_timer("first", "first", dilated(DELAY)).expect("the scheduler takes the timer");
    timers.start_single_timer("second", "second", dilated(DELAY)).expect("the scheduler takes the timer");
    let reports = Arc::clone(&reports);
    Behaviors::receive_message(move |message| {
      reports.lock().unwrap().send(message).unwrap_or(());
      Behaviors::same()
    })
  });

  assert_eq!(first_two("TypedTimerOrder", guardian, &reported), ["first", "second"]);
}
