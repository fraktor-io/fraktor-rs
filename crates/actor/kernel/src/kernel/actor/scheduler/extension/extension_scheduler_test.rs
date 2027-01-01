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

//! The driver of a system without threads looks after the wheels of its extensions, too.

use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;
use std::sync::Mutex;

use fraktor_actor_domain::actor::CatchUpTickBudget;
#[cfg(feature = "test-support")]
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;

use super::ExtensionScheduler;
use crate::kernel::actor::actor_system::configuration::{SchedulerSettings, Settings};
use crate::kernel::actor::actor_system::SystemPlatform;
use crate::kernel::actor::logging::LogPublisher;
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, Scheduler, SystemScheduler};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

const NAME: &str = "ExtensionDrive";
const TICK: Duration = Duration::from_millis(20);
const COARSE_TICK: Duration = Duration::from_millis(100);

#[derive(Default)]
struct HandClock(Mutex<Duration>);

impl HandClock {
  fn advance(&self, time: Duration) {
    *self.0.lock().unwrap() += time;
  }
}

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

struct Bench {
  clock: Arc<HandClock>,
  system: Arc<SystemScheduler>,
  extension: ExtensionScheduler,
  ran: Arc<Mutex<Vec<&'static str>>>,
}

impl Bench {
  fn new(settings: SchedulerSettings) -> Self {
    let clock = Arc::new(HandClock::default());
    let setup = ActorSystemSetup::empty()
      .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>))
      .with_setup(SchedulerSettings::new(COARSE_TICK));
    let boundary: Arc<dyn ShardBoundary> = Arc::new(ChannelBoundary::new());
    let platform = SystemPlatform::read(&Arc::downgrade(&boundary), NAME);
    let names = Settings::new(String::from(NAME), setup.clone(), None);
    let threads = platform.shared_thread_factory();
    let system = SystemScheduler::new(&setup, &names, LogPublisher::unbound(), threads, &boundary, None);
    let system = Arc::new(system);
    let named_log = ("extension", LogPublisher::unbound());
    let extension =
      ExtensionScheduler::start(Arc::clone(&system), settings, setup, &platform, &boundary, named_log).unwrap();
    Self { clock, system, extension, ran: Arc::default() }
  }

  fn book(&self, scheduler: &dyn Scheduler, delay: Duration, name: &'static str) {
    let ran = Arc::clone(&self.ran);
    let task = FnSchedulerTask::new(move || ran.lock().unwrap().push(name));
    scheduler.schedule_once(delay, Arc::new(task), Arc::new(InlineTaskExecutor::new())).unwrap();
  }

  /// Steps the wheels by hand until none of them has a due tick.
  #[cfg(feature = "test-support")]
  fn step_to_rest(&self) -> TickOutcome {
    loop {
      match self.system.next_tick() {
        | TickOutcome::Advanced => {},
        | rest => return rest,
      }
    }
  }

  fn ran(&self) -> Vec<&'static str> {
    self.ran.lock().unwrap().clone()
  }
}

#[test]
fn the_driver_waits_no_longer_than_the_next_tick_of_either_wheel() {
  let bench = Bench::new(SchedulerSettings::new(TICK));
  assert_eq!(bench.system.time_until_next_tick(), None);

  bench.book(bench.system.as_scheduler(), COARSE_TICK, "system");
  assert_eq!(bench.system.time_until_next_tick(), Some(COARSE_TICK));
  bench.book(&bench.extension, TICK, "extension");
  assert_eq!(bench.system.time_until_next_tick(), Some(TICK));
  assert!(!bench.system.needs_drive());

  bench.clock.advance(TICK * 2);
  assert!(bench.system.needs_drive());
  bench.system.fire_due_tasks(&|| {});
  assert_eq!(bench.ran(), ["extension"]);
  assert!(!bench.system.needs_drive());
}

/// The receive timeouts of the system wait for the next drive as long as this holds.
#[test]
fn a_due_task_of_the_dedicated_wheel_is_due_work_until_the_drive() {
  let bench = Bench::new(SchedulerSettings::new(TICK));
  bench.book(&bench.extension, TICK, "extension");
  assert!(!bench.system.has_due_work());

  bench.clock.advance(TICK * 2);
  assert!(bench.system.has_due_work());

  bench.system.fire_due_tasks(&|| {});
  assert_eq!(bench.ran(), ["extension"]);
  assert!(!bench.system.has_due_work());
}

#[cfg(feature = "test-support")]
#[test]
fn a_step_by_hand_moves_the_dedicated_wheel_too() {
  let bench = Bench::new(SchedulerSettings::new(TICK));
  bench.book(bench.system.as_scheduler(), COARSE_TICK, "system");
  bench.book(&bench.extension, TICK, "extension");
  assert_eq!(bench.step_to_rest(), TickOutcome::Sleep(TICK));

  bench.clock.advance(TICK * 2);
  bench.step_to_rest();
  assert_eq!(bench.ran(), ["extension"]);

  bench.clock.advance(COARSE_TICK * 2);
  bench.step_to_rest();
  assert_eq!(bench.ran(), ["extension", "system"]);
}

#[cfg(feature = "test-support")]
#[test]
fn a_step_by_hand_goes_on_until_both_wheels_have_closed() {
  let bench = Bench::new(SchedulerSettings::new(TICK));
  assert_eq!(bench.extension.close(), Ok(()));
  assert_eq!(bench.step_to_rest(), TickOutcome::Sleep(COARSE_TICK));
  assert_eq!(bench.system.close(), Ok(()));
  assert_eq!(bench.step_to_rest(), TickOutcome::Stopped);

  let bench = Bench::new(SchedulerSettings::new(TICK));
  assert_eq!(bench.system.close(), Ok(()));
  assert_eq!(bench.step_to_rest(), TickOutcome::Sleep(TICK));
}

#[test]
fn a_drive_turn_keeps_to_the_budget_of_the_dedicated_wheel() {
  let budget = CatchUpTickBudget::new(1).unwrap();
  let bench = Bench::new(SchedulerSettings::new(TICK).with_catch_up_tick_budget(budget));
  bench.book(&bench.extension, TICK, "first");
  bench.book(&bench.extension, TICK * 2, "second");
  bench.clock.advance(TICK * 3);

  let mut turns = 0;
  while bench.system.needs_drive() || bench.system.is_catching_up() {
    bench.system.fire_due_tasks_in_turn(&|| {});
    turns += 1;
    assert!(turns < 10, "the wheel catches up");
  }

  assert!(turns > 1, "one turn stepped more than a tick");
  assert_eq!(bench.ran(), ["first", "second"]);
}

#[test]
fn a_dropped_extension_leaves_nothing_to_drive() {
  let bench = Bench::new(SchedulerSettings::new(TICK));
  bench.book(&bench.extension, TICK, "extension");
  let Bench { clock, system, extension, ran } = bench;

  drop(extension);
  clock.advance(TICK * 2);

  assert_eq!(system.time_until_next_tick(), None);
  assert!(!system.needs_drive());
  system.fire_due_tasks(&|| {});
  assert!(ran.lock().unwrap().is_empty());
}
