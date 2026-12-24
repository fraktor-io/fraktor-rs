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

//! The wheel of a system that no thread moves. A scheduling call reads the
//! clock and files its task itself, so the tests hold a call after that read,
//! as `stale_clock_read_test` holds a step.

use alloc::boxed::Box;
use core::time::Duration;

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::stale_clock_read_test::{PausedStep, PausingClock};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler};
use crate::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{ChannelBoundary, CondvarSignal};
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{Clock, WakeSignal, WakeSignalFactory};

const TICK: Duration = Duration::from_millis(10);
const DELAY: Duration = Duration::from_millis(100);

/// The wheel of a system, whose clock is installed.
struct SystemWheel {
  clock: Arc<PausingClock>,
  scheduler: Arc<LightArrayRevolverScheduler>,
}

impl SystemWheel {
  /// The wheel of a system that has not started a thread for it.
  fn without_thread() -> Arc<LightArrayRevolverScheduler> {
    let boundary = Arc::new(ChannelBoundary::new());
    let settings = SchedulerSettings::new(TICK).with_ticks_per_wheel(32);
    Arc::new(LightArrayRevolverScheduler::new_with_catcher(settings, boundary, None))
  }

  /// Installs a clock that shows `ticks` ticks, when the clock before it shows
  /// `previous_now`.
  fn install(scheduler: Arc<LightArrayRevolverScheduler>, previous_now: Duration, ticks: u32) -> Self {
    let clock = Arc::new(PausingClock::new());
    clock.advance(TICK * ticks);
    scheduler.replace_clock(Arc::clone(&clock) as Arc<dyn Clock>, previous_now, TICK * ticks);
    Self { clock, scheduler }
  }

  /// A wheel moved by hand that has caught up with its clock at `ticks` ticks.
  fn at(ticks: u32) -> Self {
    let wheel = Self::install(Self::without_thread(), Duration::ZERO, 0);
    wheel.clock.advance(TICK * ticks);
    wheel.catch_up();
    wheel
  }

  fn catch_up(&self) {
    while self.scheduler.next_tick() == TickOutcome::Advanced {}
  }

  /// Moves the clock tick by tick and returns how long the task took to fire.
  fn time_to_fire(&self, fired: &AtomicBool) -> Duration {
    let mut waited = Duration::ZERO;
    self.catch_up();
    while !fired.load(Ordering::SeqCst) {
      assert!(waited < TICK * 100, "the task never fired");
      self.clock.advance(TICK);
      waited += TICK;
      self.catch_up();
    }
    waited
  }
}

fn schedule(scheduler: &LightArrayRevolverScheduler, delay: Duration) -> Arc<AtomicBool> {
  let fired = Arc::new(AtomicBool::new(false));
  let seen = Arc::clone(&fired);
  let task = Arc::new(FnSchedulerTask::new(move || seen.store(true, Ordering::SeqCst)));
  scheduler.schedule_once(delay, task, Arc::new(InlineTaskExecutor::new())).expect("schedule a task");
  fired
}

/// Another thread steps the wheel while the call is held. It does not come to
/// the queue, where it would file the task at its own time.
#[test]
fn a_call_that_is_held_counts_its_delay_from_the_time_it_read() {
  // The ticks that pass while the call is held, and those the task then waits.
  for (passed, left) in [(0, 10), (4, 6), (9, 1), (50, 1)] {
    let wheel = SystemWheel::at(3);
    let keeps_the_wheel_going = schedule(&wheel.scheduler, TICK * 90);
    let held = PausedStep::start(&wheel.clock, &wheel.scheduler, 0, |scheduler| schedule(scheduler, DELAY));
    wheel.clock.advance(TICK * passed);
    for _ in 0..passed {
      assert_eq!(wheel.scheduler.next_tick(), TickOutcome::Advanced);
    }
    let fired = held.finish();
    assert_eq!(wheel.time_to_fire(&fired), TICK * left, "held for {passed} ticks");
    assert!(!keeps_the_wheel_going.load(Ordering::SeqCst));
  }
}

#[test]
fn a_clock_installed_during_a_call_neither_hastens_nor_delays_the_task() {
  // The ticks the clock shows before and after.
  for (before, after) in [(0, 1_000), (1_000, 0)] {
    let wheel = SystemWheel::at(before);
    let held = PausedStep::start(&wheel.clock, &wheel.scheduler, 0, |scheduler| schedule(scheduler, DELAY));
    let wheel = SystemWheel::install(wheel.scheduler, wheel.clock.monotonic(), after);
    let fired = held.finish();
    assert_eq!(wheel.time_to_fire(&fired), DELAY, "from {before} ticks to {after}");
  }
}

/// The wheel counts the ticks a task has left in an `i32`, which the longest
/// delay fills on its own, without the ticks the wheel is behind.
#[test]
fn the_longest_delay_does_not_run_early_on_a_wheel_that_is_behind() {
  let longest = TICK * i32::MAX as u32;
  let wheel = SystemWheel::at(0);
  let holds_the_wheel_back = schedule(&wheel.scheduler, TICK * 90);
  wheel.clock.advance(TICK * 5);
  let fired = schedule(&wheel.scheduler, longest);
  for (passed, runs, now) in
    [(Duration::ZERO, false, "at once"), (longest - TICK, false, "a tick early"), (TICK, true, "on time")]
  {
    wheel.clock.advance(passed);
    wheel.scheduler.fire_due_tasks(&|| {});
    assert_eq!(fired.load(Ordering::SeqCst), runs, "{now}");
  }
  assert!(holds_the_wheel_back.load(Ordering::SeqCst));
}

/// A fixed-rate task whose next run is less than a tick away has no tick to
/// wait for. It runs at the next look at the wheel, as in Pekko's `checkQueue`
/// (`LightArrayRevolverScheduler.scala:291-293`), and not again in the same one.
#[test]
fn a_repeat_shorter_than_a_tick_runs_once_in_every_drive() {
  let wheel = SystemWheel::at(0);
  let runs = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&runs);
  let task = Arc::new(FnSchedulerTask::new(move || {
    counted.fetch_add(1, Ordering::SeqCst);
  }));
  let repeat = wheel
    .scheduler
    .schedule_at_fixed_rate(TICK, TICK / 10, task, Arc::new(InlineTaskExecutor::new()))
    .expect("schedule a repeat");
  wheel.clock.advance(TICK);
  // The first drive steps the tick the task was filed for and then looks at
  // the queue.
  for expected in [2, 3, 4] {
    wheel.catch_up();
    assert_eq!(runs.load(Ordering::SeqCst), expected);
  }
  // A caller that waits between its drives would not sleep at all otherwise.
  assert!(!wheel.scheduler.needs_drive(), "the repeat waits for the next tick");
  wheel.clock.advance(TICK);
  assert!(wheel.scheduler.needs_drive());
  repeat.cancel();
}

#[test]
fn a_drive_is_needed_once_a_task_has_come_due() {
  let wheel = SystemWheel::at(0);
  assert!(!wheel.scheduler.needs_drive(), "nothing is scheduled");
  let fired = schedule(&wheel.scheduler, TICK * 2);
  for (needs_drive, now) in [(false, "a tick early"), (true, "at its tick")] {
    wheel.clock.advance(TICK);
    assert_eq!(wheel.scheduler.needs_drive(), needs_drive, "{now}");
  }
  wheel.catch_up();
  assert!(fired.load(Ordering::SeqCst));
  assert!(!wheel.scheduler.needs_drive(), "the drive has run the task");
}

/// A thread of the wheel that does not come to its next look.
struct HeldThread;

impl ThreadSpawner for HeldThread {
  fn spawn(&self, _name: &str, _body: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    Ok(())
  }
}

impl WakeSignalFactory for HeldThread {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

#[test]
fn no_drive_is_needed_where_a_thread_moves_the_wheel() {
  let wheel = SystemWheel::at(0);
  let threads = MonitorableThreadFactory::new("wheel", Some(Arc::new(HeldThread)));
  LightArrayRevolverScheduler::start_background(&wheel.scheduler, Arc::new(threads), Some(&HeldThread))
    .expect("the thread starts");
  let fired = schedule(&wheel.scheduler, TICK);
  wheel.clock.advance(TICK * 3);
  assert!(!wheel.scheduler.needs_drive());
  assert!(!fired.load(Ordering::SeqCst));
}

/// A platform that has no thread left.
struct NoThreadLeft;

impl ThreadSpawner for NoThreadLeft {
  fn spawn(&self, _name: &str, _body: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    Err(NoThread::new("no thread is left".into()))
  }
}

#[test]
fn a_wheel_whose_thread_was_refused_still_moves_by_hand() {
  let wheel = SystemWheel::at(0);
  let threads = MonitorableThreadFactory::new("wheel", Some(Arc::new(NoThreadLeft)));
  LightArrayRevolverScheduler::start_background(&wheel.scheduler, Arc::new(threads), Some(&HeldThread))
    .expect_err("the platform refuses the thread");
  let fired = schedule(&wheel.scheduler, TICK);
  wheel.clock.advance(TICK);
  assert!(wheel.scheduler.needs_drive());
  wheel.catch_up();
  assert!(fired.load(Ordering::SeqCst));
}
