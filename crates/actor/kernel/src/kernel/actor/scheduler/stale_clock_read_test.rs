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
//!
//! #3020: such a step files the whole queue at the time it read, also a task
//! that was scheduled after the read, as Pekko's `nextTick` does
//! (`LightArrayRevolverScheduler.scala:332-337`, `checkQueue` 285-305).
//!
//! #3044: Pekko's one `timerThread` (267) moves the wheel, so the wheel stands
//! where it stood when the time was read. Where another thread has moved it, a
//! step reads the clock again.

use alloc::vec::Vec;
use core::time::Duration;
use std::collections::HashMap;
use std::sync::mpsc;
use std::sync::Mutex as StdMutex;
use std::thread::{self, JoinHandle, ThreadId};

use alloc::boxed::Box;
use portable_atomic::{AtomicBool, Ordering};

use super::ManualClock;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler};
use crate::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{dilated, CondvarSignal};
use fraktor_actor_domain::actor::CatchUpTickBudget;
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{Clock, WakeSignal, WakeSignalFactory};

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

  fn pause_this_thread(&self, pause: Pause) {
    self.pauses.lock().expect("lock the pauses").insert(thread::current().id(), pause);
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
      let resumed = pause.resume.recv_timeout(dilated(GIVE_UP));
      assert_ne!(resumed, Err(mpsc::RecvTimeoutError::Timeout), "the clock read was not resumed");
    }
    now
  }
}

/// The test's side of a [`Pause`].
struct Held {
  read: mpsc::Receiver<()>,
  resume: mpsc::Sender<()>,
}

impl Held {
  fn wait_for_the_read(&self) {
    self.read.recv_timeout(dilated(GIVE_UP)).expect("the thread reads the clock");
  }

  fn resume(&self) {
    self.resume.send(()).expect("the thread waits in its clock read");
  }
}

fn pause(reads_before: usize) -> (Pause, Held) {
  let (captured, read) = mpsc::channel();
  let (resume, resumed) = mpsc::channel();
  (Pause { reads_before, captured, resume: resumed }, Held { read, resume })
}

/// A thread held between its clock read and the wheel lock.
pub(super) struct PausedStep<R> {
  held: Held,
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
    let scheduler = Arc::clone(scheduler);
    Self::hold(clock, reads_before, move || step(&scheduler))
  }

  /// [`start`](Self::start) for a step that brings what it steps.
  pub(super) fn hold(
    clock: &Arc<PausingClock>,
    reads_before: usize,
    step: impl FnOnce() -> R + Send + 'static,
  ) -> Self {
    let (pause, held) = pause(reads_before);
    let clock = Arc::clone(clock);
    let thread = thread::spawn(move || {
      clock.pause_this_thread(pause);
      step()
    });
    held.wait_for_the_read();
    Self { held, thread }
  }

  /// Lets the thread go on to the wheel lock and returns what its step did.
  pub(super) fn finish(self) -> R {
    self.held.resume();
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

  fn queued(&self) -> usize {
    self.scheduler.inner.queue.with(|queue| queue.len())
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
  /// next look of the background driver, which files the task before the clock
  /// moves on.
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
fn a_task_scheduled_after_the_clock_read_counts_its_delay_from_the_read() {
  let cases = [(0, false), (50, false), (90, false), (50, true), (90, true), (100, true), (500, true)];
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
      assert_eq!(fixture.queued(), 0, "the step empties the queue before it sleeps");
      fixture.time_to_fire(&fired)
    })
    .collect();
  // Where another thread has moved the wheel, the step reads the clock again.
  let expected = [DELAY, TICK * 5, TICK, DELAY, DELAY, DELAY, DELAY];
  assert_eq!(waits, expected, "for a time stale by {cases:?} (ms, whether another thread stepped the wheel)");
}

#[test]
fn a_task_queued_while_another_thread_moves_the_wheel_counts_from_the_second_read() {
  let fixture = Fixture::new(SchedulerSettings::new(TICK));
  let fired = fixture.schedule(TICK * 3);
  let paused = PausedStep::start(&fixture.clock, &fixture.scheduler, 0, LightArrayRevolverScheduler::next_tick);
  fixture.clock.advance(TICK * 5);
  for _ in 0..5 {
    assert_eq!(fixture.scheduler.next_tick(), TickOutcome::Advanced);
  }
  paused.finish();
  assert_eq!(fixture.time_to_fire(&fired), TICK * 3);
}

#[test]
fn a_step_sleeps_up_to_the_next_tick_of_a_wheel_that_another_thread_moved() {
  let fixture = Fixture::new(SchedulerSettings::new(TICK));
  let paused = PausedStep::start(&fixture.clock, &fixture.scheduler, 0, LightArrayRevolverScheduler::next_tick);
  fixture.clock.advance(TICK * 50 + TICK / 4);
  fixture.catch_up();
  assert_eq!(paused.finish(), TickOutcome::Sleep(TICK / 4 * 3));
}

#[test]
fn the_wait_for_the_next_tick_counts_from_a_wheel_that_another_thread_moved() {
  let fixture = Fixture::new(SchedulerSettings::new(TICK));
  fixture.schedule(DELAY);
  let paused =
    PausedStep::start(&fixture.clock, &fixture.scheduler, 0, LightArrayRevolverScheduler::time_until_next_tick);
  fixture.clock.advance(TICK * 5 + TICK / 4);
  fixture.catch_up();
  assert_eq!(paused.finish(), Some(TICK / 4 * 3));
}

#[test]
fn a_budgeted_turn_with_a_stale_clock_read_files_a_later_task() {
  let budget = CatchUpTickBudget::new(1).expect("a positive budget");
  let fixture = Fixture::new(SchedulerSettings::new(TICK).with_catch_up_tick_budget(budget));
  fixture.schedule(Duration::from_secs(5));
  fixture.catch_up();
  // The turn reads the clock to skip idle ticks, to plan its ticks, and then
  // to take the queue in.
  let paused =
    PausedStep::start(&fixture.clock, &fixture.scheduler, 2, |scheduler| scheduler.fire_due_tasks_in_turn(&|| {}));
  fixture.clock.advance(TICK * 5);
  let fired = fixture.schedule(DELAY);
  paused.finish();
  assert_eq!(fixture.queued(), 0, "the turn was held in its last clock read");
  assert_eq!(fixture.time_to_fire(&fired), DELAY - TICK * 5);
}

#[test]
fn a_delay_longer_than_a_turn_of_the_wheel_survives_a_stale_clock_read() {
  let long = TICK * 70;
  let fixture = Fixture::new(SchedulerSettings::new(TICK));
  let before = fixture.schedule(long);
  let paused = PausedStep::start(&fixture.clock, &fixture.scheduler, 0, LightArrayRevolverScheduler::next_tick);
  fixture.clock.advance(TICK * 40);
  for _ in 0..40 {
    assert_eq!(fixture.scheduler.next_tick(), TickOutcome::Advanced);
  }
  let after = fixture.schedule(long);
  paused.finish();
  // The step reads the clock again at 40 ticks, and both count from there.
  fixture.clock.advance(TICK * 69);
  fixture.catch_up();
  assert!(!before.load(Ordering::SeqCst) && !after.load(Ordering::SeqCst), "no task runs a tick early");
  assert_eq!(fixture.time_to_fire(&before), TICK);
  assert!(after.load(Ordering::SeqCst));
}

/// Starts one thread, which the clock holds in its first read.
struct HeldThread {
  clock: Arc<PausingClock>,
  pause: StdMutex<Option<Pause>>,
}

impl ThreadSpawner for HeldThread {
  fn spawn(&self, _name: &str, body: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    let clock = Arc::clone(&self.clock);
    let pause = self.pause.lock().expect("lock the pause").take().expect("one thread");
    thread::spawn(move || {
      clock.pause_this_thread(pause);
      body();
    });
    Ok(())
  }
}

/// A signal that reports each wait and ends it only when it is raised, never
/// because the sleep of a tick is over.
struct RaisedOnly {
  signal: CondvarSignal,
  waits: StdMutex<mpsc::Sender<()>>,
}

impl WakeSignal for RaisedOnly {
  fn notify(&self) {
    self.signal.notify();
  }

  fn wait(&self, _max: Duration) -> bool {
    // Nobody receives once the test has ended.
    match self.waits.lock().expect("lock the waits").send(()) {
      | Ok(()) | Err(_) => {},
    }
    self.signal.wait(dilated(GIVE_UP))
  }
}

struct RaisedOnlySignals(StdMutex<mpsc::Sender<()>>);

impl WakeSignalFactory for RaisedOnlySignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    let waits = self.0.lock().expect("lock the waits").clone();
    Box::new(RaisedOnly { signal: CondvarSignal::new(), waits: StdMutex::new(waits) })
  }
}

#[test]
fn the_background_driver_files_a_task_scheduled_after_its_clock_read() {
  let fixture = Fixture::new(SchedulerSettings::new(TICK));
  let (pause, held) = pause(0);
  let held_thread = HeldThread { clock: Arc::clone(&fixture.clock), pause: StdMutex::new(Some(pause)) };
  let threads = MonitorableThreadFactory::new("wheel", Some(Arc::new(held_thread)));
  let (waits, waiting) = mpsc::channel();
  let signals = RaisedOnlySignals(StdMutex::new(waits));
  let next_wait = || waiting.recv_timeout(dilated(GIVE_UP / 2)).expect("the driver goes to sleep");
  LightArrayRevolverScheduler::start_background(&fixture.scheduler, Arc::new(threads), Some(&signals))
    .expect("the thread starts");
  held.wait_for_the_read();
  fixture.clock.advance(TICK * 5);
  let fired = fixture.schedule(DELAY);
  held.resume();

  next_wait();
  assert_eq!(fixture.queued(), 0, "the held step filed the task before its first wait");
  // The call raises no signal. The sleep of the driver ends, and the driver steps
  // up to the clock before its second wait.
  fixture.scheduler.inner.wake_driver();
  next_wait();
  for (elapsed, due) in [(DELAY - TICK * 6, false), (TICK, true)] {
    fixture.clock.advance(elapsed);
    fixture.scheduler.inner.wake_driver();
    next_wait();
    assert_eq!(fired.load(Ordering::SeqCst), due);
  }
  assert_eq!(fixture.scheduler.close(), Ok(()));
}
