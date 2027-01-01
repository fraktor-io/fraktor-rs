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

//! Ported from Pekko's `org.apache.pekko.util.ScheduledClockSpec`
//! (`actor-tests/src/test/scala/org/apache/pekko/util/ScheduledClockSpec.scala`).
//!
//! `ScheduledClock` is `private[pekko]`, so its cases are here. A thread turns the wheel of
//! the scheduler, and each task runs on a thread of its own, as on `system.dispatcher`.

mod scheduled_clock_mbt_test;

use alloc::boxed::Box;
use core::array;
use core::time::Duration;
use std::thread;
use std::time::Instant;

use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::{Clock, ExecutionFailure};

use super::ScheduledClock;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::{
  FnSchedulerTask, LightArrayRevolverScheduler, ScheduleError, Scheduler, TaskExecutor,
};
use crate::kernel::sync::Arc;
use crate::kernel::tests::dilated;
use crate::kernel::timing::clock::Clock as _;

/// `System.nanoTime`.
struct NanoTime(Instant);

impl Clock for NanoTime {
  fn monotonic(&self) -> Duration {
    self.0.elapsed()
  }
}

struct Threads;

impl TaskExecutor for Threads {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    thread::spawn(task);
    Ok(())
  }
}

/// A scheduler whose wheel turns until the test ends.
struct Turning {
  scheduler: Arc<LightArrayRevolverScheduler>,
  nano_time: Arc<dyn Clock>,
}

impl Turning {
  fn new() -> Self {
    let nano_time: Arc<dyn Clock> = Arc::new(NanoTime(Instant::now()));
    let scheduler = Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::defaults(), Arc::clone(&nano_time)));
    let wheel = Arc::clone(&scheduler);
    thread::spawn(move || {
      while !wheel.is_closed() {
        if let TickOutcome::Sleep(rest) = wheel.next_tick() {
          thread::sleep(rest);
        }
      }
    });
    Self { scheduler, nano_time }
  }

  fn clock(&self, update_interval: Duration) -> Result<ScheduledClock, ScheduleError> {
    ScheduledClock::new(update_interval, &*self.scheduler, Arc::new(Threads), Arc::clone(&self.nano_time))
  }
}

impl Drop for Turning {
  fn drop(&mut self) {
    self.scheduler.close().unwrap_or_default();
  }
}

// ScheduledClock must: update at given interval
#[test]
fn update_at_given_interval() {
  let interval = dilated(Duration::from_millis(100));
  let nanos = interval.as_nanos() as i64;
  let turning = Turning::new();
  let clock = turning.clock(interval).expect("the scheduler takes the update");
  let first = clock.current_time();
  // The interval is much shorter, but a pause must not make the test fail.
  thread::sleep(dilated(Duration::from_secs(2)));
  let second = clock.current_time();
  assert!(second.wrapping_sub(first) >= nanos, "{first} and {second}");

  thread::sleep(dilated(Duration::from_secs(2)));
  let third = clock.current_time();
  assert!(third.wrapping_sub(second) >= nanos, "{second} and {third}");
}

// ScheduledClock must: increment each call to currentTime
#[test]
fn increment_each_call_to_current_time() {
  let turning = Turning::new();
  // No update comes.
  let clock = turning.clock(dilated(Duration::from_secs(10))).expect("the scheduler takes the update");
  let first = clock.current_time();
  assert_eq!([clock.current_time(), clock.current_time()].map(|time| time.wrapping_sub(first)), [1, 2]);
}

// ScheduledClock must: not go backwards
#[test]
fn not_go_backwards() {
  let turning = Turning::new();
  let clock = Arc::new(turning.clock(dilated(Duration::from_millis(20))).expect("the scheduler takes the update"));
  let background_tasks: [_; 3] = array::from_fn(|_| {
    let clock = Arc::clone(&clock);
    let calls = FnSchedulerTask::new(move || {
      for _ in 0..1000 {
        clock.current_time();
      }
    });
    let every = dilated(Duration::from_millis(10));
    turning.scheduler.schedule_with_fixed_delay(every, every, Arc::new(calls), Arc::new(Threads)).expect("it is open")
  });

  let mut last = clock.current_time();
  for call in 1..=1_000_000 {
    let time = clock.current_time();
    assert!(time.wrapping_sub(last) >= 0, "{time} comes after {last}");
    last = time;
    if call % 100_000 == 0 {
      thread::sleep(dilated(Duration::from_millis(10)));
    }
  }
  for task in background_tasks {
    task.cancel();
  }
}

#[test]
fn an_earlier_time_counts_from_the_last_time_and_adds_nothing() {
  let turning = Turning::new();
  let clock = turning.clock(dilated(Duration::from_secs(10))).expect("the scheduler takes the update");
  let time = clock.current_time();
  assert_eq!(clock.earlier_time(Duration::from_millis(5)), time.wrapping_sub(5_000_000));
  assert_eq!(clock.earlier_time(Duration::ZERO), time);
}

#[test]
fn a_clock_without_an_interval_is_refused() {
  assert!(matches!(Turning::new().clock(Duration::ZERO), Err(ScheduleError::InvalidPeriod(_))));
}
