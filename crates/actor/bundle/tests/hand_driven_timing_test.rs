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

// The scheduler of a system that its caller drives: no thread moves the wheel.
// Pekko's actor module has no such system, because a thread of its own always
// moves the wheel (`LightArrayRevolverScheduler.scala:267`). The scheduler of
// its test kit is driven by hand, and there a delay counts from the call
// (`ExplicitlyTriggeredScheduler.scala:114`). These cases are fraktor's own
// and are not counted in the ledger.

use core::time::Duration;
use std::mem;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, LightArrayRevolverScheduler, Scheduler};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_port::Clock;

use super::support::SplitMix64;

const TICK: Duration = Duration::from_millis(10);

#[derive(Clone, Default)]
struct ControlledClock(Arc<AtomicU64>);

impl ControlledClock {
  fn now(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }

  fn advance(&self, by: Duration) {
    self.0.fetch_add(by.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    self.now()
  }
}

/// How a test asks the scheduler for a run.
#[derive(Clone, Copy, Debug)]
enum Request {
  Once,
  FixedDelay,
  FixedRate,
}

struct World {
  system: ActorSystem,
  clock: ControlledClock,
  ran: Arc<Mutex<Vec<u64>>>,
}

impl World {
  fn new(settings: SchedulerSettings) -> Self {
    Self::start(ActorSystemSetup::empty().with_setup(settings), ControlledClock::default())
  }

  /// A system that runs on a wheel its setup makes.
  fn on_injected_wheel(settings: SchedulerSettings) -> Self {
    let clock = ControlledClock::default();
    let read = clock.clone();
    let wheel =
      move || Arc::new(LightArrayRevolverScheduler::new(settings, Arc::new(read.clone()))) as Arc<dyn Scheduler>;
    Self::start(ActorSystemSetup::empty().with_setup(SchedulerSetup::new(wheel)), clock)
  }

  fn start(setup: ActorSystemSetup, clock: ControlledClock) -> Self {
    let system = ActorSystem::with_setup("HandDrivenTiming", Arc::new(ChannelBoundary::new()), setup);
    system.set_clock(Arc::new(clock.clone()));
    Self { system, clock, ran: Arc::default() }
  }

  /// Asks for a run after `delay` that notes `id`.
  fn ask(&self, request: Request, id: u64, delay: Duration) {
    let ran = Arc::clone(&self.ran);
    let task = Arc::new(FnSchedulerTask::new(move || ran.lock().unwrap().push(id)));
    let (scheduler, executor) = (self.system.scheduler(), self.system.default_task_executor());
    let a_year = Duration::from_secs(1_000_000);
    match request {
      | Request::Once => scheduler.schedule_once(delay, task, executor),
      | Request::FixedDelay => scheduler.schedule_with_fixed_delay(delay, a_year, task, executor),
      | Request::FixedRate => scheduler.schedule_at_fixed_rate(delay, a_year, task, executor),
    }
    .expect("schedule a task");
  }

  /// Drives the system after `by` more of its time, and returns what ran.
  fn drive_after(&mut self, by: Duration) -> Vec<u64> {
    self.clock.advance(by);
    self.system.run_until_idle();
    mem::take(&mut *self.ran.lock().unwrap())
  }
}

fn check_a_delay_counts_from_the_call(new_world: fn(SchedulerSettings) -> World) {
  let just_before = Duration::from_millis(1);
  // The call may come between two ticks of the wheel, and 600 ticks are more
  // than one turn of the wheel.
  for after_a_tick in [0, 1, 9].map(Duration::from_millis) {
    for delay in [1, 5, 600].map(|ticks| TICK * ticks) {
      for request in [Request::Once, Request::FixedDelay, Request::FixedRate] {
        for driven_before in [true, false] {
          let mut world = new_world(SchedulerSettings::new(TICK));
          world.ask(Request::Once, 0, TICK * 10_000);
          world.drive_after(after_a_tick);

          world.ask(request, 1, delay);
          let case = format!("{request:?} of {delay:?}, asked {after_a_tick:?} after a tick");
          let mut left = delay + TICK;
          if driven_before {
            assert!(world.drive_after(delay - just_before).is_empty(), "{case} ran before its delay had passed");
            left = just_before + TICK;
          }
          assert_eq!(world.drive_after(left), [1], "{case}, driven before it was due: {driven_before}");
        }
      }
    }
  }
}

#[test]
fn a_delay_counts_from_the_call_that_asks_for_it() {
  check_a_delay_counts_from_the_call(World::new);
}

#[test]
fn a_delay_counts_from_the_call_on_a_wheel_the_setup_makes() {
  check_a_delay_counts_from_the_call(World::on_injected_wheel);
}

/// A wheel of 8 ticks goes round many times in these runs. The drive may pass
/// over a turn in which nothing is due, but not over a deadline in it, and
/// deadlines of one tick keep the order in which they were asked for.
#[test]
fn every_deadline_runs_on_time_and_in_order_however_far_the_clock_jumps() {
  const TURN: u32 = 8;
  let mut runs_of_one_drive = 0;
  for seed in 1..=64 {
    let mut random = SplitMix64::new(seed);
    let mut world = World::new(SchedulerSettings::new(TICK).with_ticks_per_wheel(TURN));
    let mut now = 0;
    let mut waiting = Vec::new();
    for id in 0..200 {
      let ticks = 1 + random.below(20 * u64::from(TURN)) as u32;
      world.ask(Request::Once, id, TICK * ticks);
      waiting.push((now + ticks, id));
      let jump = match random.below(8) {
        | 0 => random.below(30 * u64::from(TURN)) as u32,
        | 1 | 2 => random.below(4) as u32,
        | _ => continue,
      };
      now += jump;
      let (mut due, later): (Vec<_>, Vec<_>) = waiting.into_iter().partition(|&(at, _)| at <= now);
      due.sort_unstable();
      let ran = world.drive_after(TICK * jump);
      assert_eq!(ran, due.into_iter().map(|(_, id)| id).collect::<Vec<_>>(), "seed {seed}, tick {now}");
      runs_of_one_drive = runs_of_one_drive.max(ran.len());
      waiting = later;
    }
  }
  assert!(runs_of_one_drive > 20, "a jump passed many deadlines at once");
}
