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

//! The sleep of the scheduler's thread between two looks at the wheel (#3245).
//!
//! In Pekko a scheduling call only puts its task on the queue
//! (`LightArrayRevolverScheduler.scala:235-236`). The thread takes the queue in
//! before each sleep, which ends at the next tick (331-338).

use alloc::boxed::Box;
use core::time::Duration;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Mutex as StdMutex;
use std::thread;

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::ManualClock;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler};
use crate::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{dilated, CondvarSignal};
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{Clock, WakeSignal, WakeSignalFactory};

const TICK: Duration = Duration::from_millis(10);
const GIVE_UP: Duration = Duration::from_secs(10);

/// What the thread of the scheduler does.
#[derive(Debug, PartialEq, Eq)]
enum Seen {
  Sleeps(Duration),
  Ends,
}

/// A signal that counts its raises, reports each sleep on it, and ends a sleep
/// only when it is raised, never because the time is over.
struct CountedSignal {
  signal: CondvarSignal,
  raises: Arc<AtomicUsize>,
  seen: Sender<Seen>,
}

impl WakeSignal for CountedSignal {
  fn notify(&self) {
    self.raises.fetch_add(1, Ordering::SeqCst);
    self.signal.notify();
  }

  fn wait(&self, max: Duration) -> bool {
    // Nobody receives once the test has ended.
    self.seen.send(Seen::Sleeps(max)).ok();
    self.signal.wait(dilated(GIVE_UP))
  }
}

/// Makes the signal that the thread sleeps on first, and then the one that
/// `close` waits for.
struct Signals(StdMutex<Option<CountedSignal>>);

impl WakeSignalFactory for Signals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    match self.0.lock().expect("lock the signal").take() {
      | Some(of_the_thread) => Box::new(of_the_thread),
      | None => Box::new(CondvarSignal::new()),
    }
  }
}

struct Threads(Sender<Seen>);

impl ThreadSpawner for Threads {
  fn spawn(&self, _name: &str, body: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    let seen = self.0.clone();
    thread::spawn(move || {
      body();
      seen.send(Seen::Ends).ok();
    });
    Ok(())
  }
}

/// A scheduler on a clock moved by hand, whose thread sleeps.
struct Sleeping {
  clock: Arc<ManualClock>,
  scheduler: Arc<LightArrayRevolverScheduler>,
  raises: Arc<AtomicUsize>,
  seen: Receiver<Seen>,
}

impl Sleeping {
  fn start() -> Self {
    let clock = Arc::new(ManualClock::new(0));
    let settings = SchedulerSettings::new(TICK);
    let scheduler = Arc::new(LightArrayRevolverScheduler::new(settings, Arc::clone(&clock) as Arc<dyn Clock>));
    let raises = Arc::new(AtomicUsize::new(0));
    let (sender, seen) = mpsc::channel();
    let signal = CountedSignal { signal: CondvarSignal::new(), raises: Arc::clone(&raises), seen: sender.clone() };
    let threads = MonitorableThreadFactory::new("wheel", Some(Arc::new(Threads(sender))));
    let signals = Signals(StdMutex::new(Some(signal)));
    LightArrayRevolverScheduler::start_background(&scheduler, Arc::new(threads), Some(&signals))
      .expect("the thread starts");
    let sleeping = Self { clock, scheduler, raises, seen };
    sleeping.expect_next(&Seen::Sleeps(TICK));
    sleeping
  }

  fn expect_next(&self, expected: &Seen) {
    let seen = self.seen.recv_timeout(dilated(GIVE_UP / 2)).expect("the thread goes on");
    assert_eq!(&seen, expected);
  }

  /// Lets the sleep of the thread end after `time`, and waits for the next one.
  fn sleep_ends_after(&self, time: Duration) {
    self.clock.advance(time);
    self.scheduler.inner.wake_driver();
    self.expect_next(&Seen::Sleeps(TICK));
  }

  fn queued(&self) -> usize {
    self.scheduler.inner.queue.with(|queue| queue.len())
  }
}

#[test]
fn a_scheduling_call_leaves_the_sleeping_thread_alone_and_close_ends_its_sleep() {
  let sleeping = Sleeping::start();
  let task = || Arc::new(FnSchedulerTask::new(|| {}));
  let executor = || Arc::new(InlineTaskExecutor::new());
  let scheduler = &sleeping.scheduler;
  scheduler.schedule_once(TICK, task(), executor()).expect("schedule once");
  scheduler.schedule_with_fixed_delay(TICK, TICK, task(), executor()).expect("schedule with a fixed delay");
  scheduler.schedule_at_fixed_rate(TICK, TICK, task(), executor()).expect("schedule at a fixed rate");
  assert_eq!(sleeping.raises.load(Ordering::SeqCst), 0, "the tasks wait for the next tick");
  assert_eq!(sleeping.queued(), 3);

  scheduler.close();
  assert_eq!(sleeping.raises.load(Ordering::SeqCst), 1);
  sleeping.expect_next(&Seen::Ends);
}

#[test]
fn a_task_scheduled_during_a_sleep_counts_its_delay_from_the_end_of_the_sleep() {
  let sleeping = Sleeping::start();
  let fired = Arc::new(AtomicBool::new(false));
  let seen = Arc::clone(&fired);
  let task = Arc::new(FnSchedulerTask::new(move || seen.store(true, Ordering::SeqCst)));
  sleeping.scheduler.schedule_once(TICK, task, Arc::new(InlineTaskExecutor::new())).expect("schedule once");

  for (queued, has_fired) in [(0, false), (0, true)] {
    assert!(!fired.load(Ordering::SeqCst));
    sleeping.sleep_ends_after(TICK);
    assert_eq!((sleeping.queued(), fired.load(Ordering::SeqCst)), (queued, has_fired));
  }
  sleeping.scheduler.close();
}
