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

//! #2276: a thread that is paused between its clock read and the wheel lock
//! comes back with a stale time. The clock here pauses a thread's read, so the
//! tests force that order without waiting on real time.

use alloc::vec::Vec;
use core::time::Duration;
use std::collections::HashMap;
use std::sync::mpsc;
use std::sync::Mutex as StdMutex;
use std::thread::{self, JoinHandle, ThreadId};

use portable_atomic::{AtomicBool, Ordering};

use super::ManualClock;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler};
use crate::kernel::sync::Arc;
use crate::kernel::tests::dilated;
use fraktor_actor_kernel_domain::actor::CatchUpTickBudget;
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;

const TICK: Duration = Duration::from_millis(10);
const DELAY: Duration = Duration::from_millis(100);
const GIVE_UP: Duration = Duration::from_secs(10);

/// Lets `reads_before` reads of a thread through and holds the next one.
struct Pause {
  reads_before: usize,
  captured: mpsc::Sender<()>,
  resume: mpsc::Receiver<()>,
}

/// A clock moved by hand that can hold a thread after it took the time.
pub(super) struct PausingClock {
  time: ManualClock,
  pauses: StdMutex<HashMap<ThreadId, Pause>>,
}

impl PausingClock {
  pub(super) fn new() -> Self {
    Self { time: ManualClock::new(0), pauses: StdMutex::new(HashMap::new()) }
  }

  pub(super) fn advance(&self, by: Duration) {
    self.time.advance(by);
  }

  fn pause_of_this_read(&self) -> Option<Pause> {
    let mut pauses = self.pauses.lock().expect("lock the pauses");
    let reader = thread::current().id();
    let pause = pauses.get_mut(&reader)?;
    if pause.reads_before == 0 {
      return pauses.remove(&reader);
    }
    pause.reads_before -= 1;
    None
  }
}

impl Clock for PausingClock {
  fn monotonic(&self) -> Duration {
    let now = self.time.monotonic();
    if let Some(pause) = self.pause_of_this_read() {
      pause.captured.send(()).expect("the test waits for the read");
      if pause.resume.recv_timeout(dilated(GIVE_UP)) == Err(mpsc::RecvTimeoutError::Timeout) {
        panic!("the clock read was not resumed");
      }
    }
    now
  }
}

/// A thread held between its clock read and the wheel lock.
pub(super) struct PausedStep<R> {
  resume: mpsc::Sender<()>,
  thread: JoinHandle<R>,
}

impl<R: Send + 'static> PausedStep<R> {
  /// Runs `step` on a thread of its own and returns once the thread holds the
  /// time of the clock read that follows `reads_before` others.
  pub(super) fn start(
    clock: &Arc<PausingClock>,
    scheduler: &Arc<LightArrayRevolverScheduler>,
    reads_before: usize,
    step: impl FnOnce(&LightArrayRevolverScheduler) -> R + Send + 'static,
  ) -> Self {
    let (captured, read) = mpsc::channel();
    let (resume, resumed) = mpsc::channel();
    let clock = Arc::clone(clock);
    let scheduler = Arc::clone(scheduler);
    let thread = thread::spawn(move || {
      let pause = Pause { reads_before, captured, resume: resumed };
      clock.pauses.lock().expect("lock the pauses").insert(thread::current().id(), pause);
      step(&scheduler)
    });
    read.recv_timeout(dilated(GIVE_UP)).expect("the thread reads the clock");
    Self { resume, thread }
  }

  /// Lets the thread go on to the wheel lock and returns what its step did.
  pub(super) fn finish(self) -> R {
    self.resume.send(()).expect("the thread waits in its clock read");
    self.thread.join().expect("the step ends")
  }
}

struct Fixture {
  clock: Arc<PausingClock>,
  scheduler: Arc<LightArrayRevolverScheduler>,
}

impl Fixture {
  /// A scheduler whose wheel has caught up with the clock at time 0.
  fn new(settings: SchedulerSettings) -> Self {
    let clock = Arc::new(PausingClock::new());
    let scheduler =
      LightArrayRevolverScheduler::new(settings.with_ticks_per_wheel(32), Arc::clone(&clock) as Arc<dyn Clock>);
    let fixture = Self { clock, scheduler: Arc::new(scheduler) };
    fixture.catch_up();
    fixture
  }

  fn catch_up(&self) {
    while self.scheduler.next_tick() == TickOutcome::Advanced {}
  }

  fn schedule(&self, delay: Duration) -> Arc<AtomicBool> {
    let fired = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&fired);
    self
      .scheduler
      .schedule_once(
        delay,
        Arc::new(FnSchedulerTask::new(move || seen.store(true, Ordering::SeqCst))),
        Arc::new(InlineTaskExecutor::new()),
      )
      .expect("schedule a task");
    fired
  }

  /// Steps the scheduler until it sleeps, then moves the clock tick by tick
  /// and returns how long the task took to fire. The first step stands for the
  /// background driver: scheduling a task raises its signal, which is kept
  /// until the driver waits, so its next step files the task at once.
  fn time_to_fire(&self, fired: &AtomicBool) -> Duration {
    self.catch_up();
    let mut waited = Duration::ZERO;
    while !fired.load(Ordering::SeqCst) {
      assert!(waited < TICK * 100, "the task never fired");
      self.clock.advance(TICK);
      waited += TICK;
      self.catch_up();
    }
    waited
  }
}

#[test]
fn a_stale_clock_read_neither_hastens_nor_delays_a_task_scheduled_after_it() {
  let cases = [(50, false), (50, true), (100, true), (500, true)];
  let waits: Vec<Duration> = cases
    .iter()
    .map(|&(stale_by, other_thread_steps)| {
      let fixture = Fixture::new(SchedulerSettings::new(TICK));
      let paused = PausedStep::start(&fixture.clock, &fixture.scheduler, 0, LightArrayRevolverScheduler::next_tick);
      fixture.clock.advance(Duration::from_millis(stale_by));
      if other_thread_steps {
        fixture.catch_up();
      }
      let fired = fixture.schedule(DELAY);
      paused.finish();
      fixture.time_to_fire(&fired)
    })
    .collect();
  assert_eq!(waits, [DELAY; 4], "for a time stale by {cases:?} (ms, whether another thread stepped the wheel)");
}

#[test]
fn a_task_the_wheel_passed_before_it_was_filed_fires_at_the_next_tick() {
  let fixture = Fixture::new(SchedulerSettings::new(TICK));
  let fired = fixture.schedule(TICK);
  let paused = PausedStep::start(&fixture.clock, &fixture.scheduler, 0, LightArrayRevolverScheduler::next_tick);
  fixture.clock.advance(TICK * 5);
  for _ in 0..5 {
    assert_eq!(fixture.scheduler.next_tick(), TickOutcome::Advanced);
  }
  paused.finish();
  assert_eq!(fixture.time_to_fire(&fired), TICK);
}

#[test]
fn a_stale_clock_read_sleeps_at_most_one_tick() {
  let fixture = Fixture::new(SchedulerSettings::new(TICK));
  let paused = PausedStep::start(&fixture.clock, &fixture.scheduler, 0, LightArrayRevolverScheduler::next_tick);
  fixture.clock.advance(TICK * 50);
  fixture.catch_up();
  assert_eq!(paused.finish(), TickOutcome::Sleep(TICK));
}

#[test]
fn a_stale_clock_read_waits_at_most_one_tick_for_the_next() {
  let fixture = Fixture::new(SchedulerSettings::new(TICK));
  fixture.schedule(DELAY);
  let paused =
    PausedStep::start(&fixture.clock, &fixture.scheduler, 0, LightArrayRevolverScheduler::time_until_next_tick);
  fixture.clock.advance(TICK * 5);
  fixture.catch_up();
  assert_eq!(paused.finish(), Some(TICK));
}

#[test]
fn a_budgeted_turn_with_a_stale_clock_read_leaves_a_later_task_in_the_queue() {
  let budget = CatchUpTickBudget::new(1).expect("a positive budget");
  let fixture = Fixture::new(SchedulerSettings::new(TICK).with_catch_up_tick_budget(budget));
  fixture.schedule(Duration::from_secs(5));
  fixture.catch_up();
  // The turn reads the clock to skip idle ticks, to plan its ticks, and then
  // to take the queue in.
  let paused =
    PausedStep::start(&fixture.clock, &fixture.scheduler, 2, LightArrayRevolverScheduler::fire_due_tasks_in_turn);
  fixture.clock.advance(TICK * 5);
  let fired = fixture.schedule(DELAY);
  paused.finish();
  assert_eq!(fixture.time_to_fire(&fired), DELAY);
}
