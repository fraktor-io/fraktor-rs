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
use core::any::Any;
use core::time::Duration;

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::stale_clock_read_test::{PausedStep, PausingClock};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use crate::kernel::actor::scheduler::wheel::TickDriver;
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;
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
  /// A wheel moved by hand with a fixed clock that has caught up with its clock at `ticks` ticks.
  fn at(ticks: u32) -> Self {
    let clock = Arc::new(PausingClock::new());
    let boundary = Arc::new(ChannelBoundary::new());
    let settings = SchedulerSettings::new(TICK).with_ticks_per_wheel(32);
    let scheduler = Arc::new(LightArrayRevolverScheduler::new_with_clock(
      settings,
      boundary,
      None,
      Some(Arc::clone(&clock) as Arc<dyn Clock>),
    ));
    let wheel = Self { clock, scheduler };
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
  // The ticks that pass while the call is held, and those the task then waits. A
  // task that is overdue by then runs in the next drive, though the clock stands
  // (`ExplicitlyTriggeredScheduler.scala:83-90`, 93-108, 114).
  for (passed, left) in [(0, 10), (4, 6), (9, 1), (10, 0), (50, 0)] {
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

/// A platform whose scheduler has a thread that does not come to its next look,
/// and that shows the time of a clock moved by hand.
struct HeldThreadBoundary {
  channel: ChannelBoundary,
  clock: Arc<PausingClock>,
}

impl ShardBoundary for HeldThreadBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.clock.monotonic())
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::new(HeldThread))
  }

  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.channel.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.channel.has_pending()
  }

  fn close(&self) {
    self.channel.close();
  }
}

fn schedule_in(system: &ActorSystem, delay: Duration) -> Arc<AtomicBool> {
  let fired = Arc::new(AtomicBool::new(false));
  let seen = Arc::clone(&fired);
  let task = Arc::new(FnSchedulerTask::new(move || seen.store(true, Ordering::SeqCst)));
  system.scheduler().schedule_once(delay, task, Arc::new(InlineTaskExecutor::new())).expect("schedule a task");
  fired
}

/// Pekko's `timerThread` alone steps the wheel
/// (`LightArrayRevolverScheduler.scala:267`, `nextTick` 331-369).
#[test]
fn a_drive_of_the_system_leaves_the_wheel_to_its_thread() {
  let clock = Arc::new(PausingClock::new());
  let boundary = Arc::new(HeldThreadBoundary { channel: ChannelBoundary::new(), clock: Arc::clone(&clock) });
  let settings = SchedulerSettings::new(TICK).with_ticks_per_wheel(32);
  let mut system = ActorSystem::with_setup("HeldWheel", boundary, ActorSystemSetup::empty().with_setup(settings));
  let scheduler = system.scheduler();
  let wheel = (scheduler.as_ref() as &dyn Any).downcast_ref::<LightArrayRevolverScheduler>().expect("the wheel");
  assert!(wheel.drives_itself());
  let fired = schedule_in(&system, TICK);
  let queued = wheel.inner.queue.with(|queue| queue.len());
  clock.advance(TICK * 3);

  let weak = system.downgrade();
  weak.run_until_idle();
  weak.run_one();
  system.run_until_idle();
  system.run_one();
  assert_ne!(wheel.next_tick(), TickOutcome::Advanced);

  assert_eq!(wheel.inner.queue.with(|queue| queue.len()), queued, "a drive took the queue in");
  assert!(!fired.load(Ordering::SeqCst), "a drive ran the task");
  wheel.inner.driver_tick(TickDriver::PlatformClock);
  assert_eq!(wheel.inner.queue.with(|queue| queue.len()), 0, "the thread takes the queue in");
}

/// A call leaves the longest delay to the next drive while the wheel is behind
/// the clock. A drive on another thread, held since before the wheel moved, must
/// not count that delay from the time it read then.
#[test]
fn a_held_drive_does_not_use_its_time_on_a_wheel_that_another_thread_moved() {
  let drives: [fn(&WeakActorSystem); 2] = [WeakActorSystem::run_until_idle, |system| {
    system.run_one();
  }];
  let longest = TICK * i32::MAX as u32;
  for (index, drive) in drives.into_iter().enumerate() {
    let clock = Arc::new(PausingClock::new());
    let setup = ActorSystemSetup::empty()
      .with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32))
      .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
    let mut system = ActorSystem::with_setup("HeldDrive", Arc::new(ChannelBoundary::new()), setup);
    let holds_the_wheel_back = schedule_in(&system, TICK * 90);
    system.run_until_idle();
    let weak = system.downgrade();
    // The second read is the one of the step itself.
    let held = PausedStep::hold(&clock, 1, move || drive(&weak));
    clock.advance(TICK * 5);
    system.run_until_idle();
    clock.advance(TICK * 3);
    let fired = schedule_in(&system, longest);
    held.finish();

    clock.advance(longest - TICK);
    system.run_until_idle();
    assert!(holds_the_wheel_back.load(Ordering::SeqCst));
    assert!(!fired.load(Ordering::SeqCst), "drive {index} filed the task at its old time");
    clock.advance(TICK);
    system.run_until_idle();
    assert!(fired.load(Ordering::SeqCst), "drive {index} filed the task too late");
  }
}
