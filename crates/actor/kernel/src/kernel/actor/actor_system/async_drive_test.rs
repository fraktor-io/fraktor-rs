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

//! #1710: the catch-up tick budget on the drives of a system. A task is due
//! ten ticks after the first turn takes it in, and the clock then jumps by
//! twenty ticks. With a budget of four ticks, a turn of `drive_async` stops
//! at the budget and the driver runs the next turn without a wake, so the
//! task fires on the third turn. Without a budget, and in `run_until_idle`
//! and `terminate_and_run` whatever the budget, the first drive fires it.

use alloc::vec::Vec;
use core::time::Duration;

use portable_atomic::{AtomicU64, AtomicUsize, Ordering};

use super::{DriveTurn, DrivenSystem};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, TaskExecutor};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;
use fraktor_actor_kernel_domain::actor::CatchUpTickBudget;
use fraktor_actor_port::Clock;

const TICK: Duration = Duration::from_millis(10);

struct ManualClock {
  nanos: AtomicU64,
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::SeqCst))
  }
}

impl ManualClock {
  fn advance(&self, by: Duration) {
    self.nanos.fetch_add(by.as_nanos() as u64, Ordering::SeqCst);
  }
}

/// A system whose scheduler holds one task due ten ticks after the first
/// drive takes it in.
struct Jumped {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  fired: Arc<AtomicUsize>,
}

impl Jumped {
  fn new(budget: Option<u64>) -> Self {
    let mut settings = SchedulerSettings::new(TICK);
    if let Some(max_ticks) = budget {
      settings = settings.with_catch_up_tick_budget(CatchUpTickBudget::new(max_ticks).expect("a positive budget"));
    }
    let clock = Arc::new(ManualClock { nanos: AtomicU64::new(0) });
    let system = ActorSystem::with_setup(
      "SchedulerCatchUp",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty()
        .with_setup(settings)
        .with_setup(crate::kernel::actor::setup::ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
    );
    let fired = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&fired);
    let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
    system
      .scheduler()
      .schedule_once(
        TICK * 10,
        Arc::new(FnSchedulerTask::new(move || {
          counted.fetch_add(1, Ordering::SeqCst);
        })),
        executor,
      )
      .expect("schedule the task");
    Self { system, clock, fired }
  }

  /// Takes the task into the wheel, then jumps the clock by twenty ticks.
  fn take_in_and_jump(&mut self) {
    assert!(!self.system.run_one(), "the first turn delivers nothing");
    assert_eq!(self.fired.load(Ordering::SeqCst), 0);
    self.clock.advance(TICK * 20);
  }
}

/// Drives turns of `drive_async` until one goes idle, and returns, per turn,
/// whether it was ready for another turn and how often the task had fired.
fn drive_until_idle(system: ActorSystem, fired: &AtomicUsize) -> Vec<(bool, usize)> {
  let mut turns = Vec::new();
  let mut driven = DrivenSystem::new(system, drop);
  loop {
    assert!(turns.len() < 20, "the driver goes idle: {turns:?}");
    match driven.drive_turn(false) {
      | DriveTurn::Ready(next) => {
        turns.push((true, fired.load(Ordering::SeqCst)));
        driven = next;
      },
      | DriveTurn::Idle(_) => {
        turns.push((false, fired.load(Ordering::SeqCst)));
        return turns;
      },
      | DriveTurn::Finished(_) => panic!("the system does not terminate"),
    }
  }
}

#[test]
fn a_budgeted_turn_stops_at_the_budget_and_the_next_turn_goes_on_without_a_wake() {
  let mut jumped = Jumped::new(Some(4));
  jumped.take_in_and_jump();
  // Turns step ticks 1-4 and 5-8, each ready for the next; the third steps
  // ticks 9-10, fires the task and goes idle.
  assert_eq!(drive_until_idle(jumped.system, &jumped.fired), [(true, 0), (true, 0), (false, 1)]);
}

#[test]
fn a_weak_handle_run_one_stops_at_the_budget_and_the_next_call_goes_on() {
  let mut jumped = Jumped::new(Some(4));
  jumped.take_in_and_jump();
  let weak = jumped.system.downgrade();
  let fired_after_each = (0..3)
    .map(|_| {
      assert!(!weak.run_one(), "a turn of scheduler work delivers no message");
      jumped.fired.load(Ordering::SeqCst)
    })
    .collect::<Vec<_>>();
  assert_eq!(fired_after_each, [0, 0, 1], "ticks 1-4, 5-8, then 9-10 fire the task");
}

#[test]
fn a_budgeted_turn_leaves_a_tick_the_clock_passed_during_it_to_the_next_turn() {
  let jumped = Jumped::new(Some(2));
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let ran = Arc::new(spin::Mutex::new(Vec::new()));
  let (clock, first) = (Arc::clone(&jumped.clock), Arc::clone(&ran));
  let advancing = FnSchedulerTask::new(move || {
    first.lock().push("advances");
    clock.advance(TICK);
  });
  let second = Arc::clone(&ran);
  let later = FnSchedulerTask::new(move || second.lock().push("later"));
  let scheduler = jumped.system.scheduler();
  scheduler.schedule_once(TICK * 2, Arc::new(advancing), Arc::clone(&executor)).expect("schedule the advancing task");
  scheduler.schedule_once(TICK * 3, Arc::new(later), executor).expect("schedule the later task");
  let mut system = jumped.system;
  assert!(!system.run_one(), "the first turn takes the tasks in at tick 1");
  jumped.clock.advance(TICK * 2);
  // Two ticks behind with a budget of 2: the turn steps ticks 1 and 2, and the
  // task at tick 2 moves the clock to tick 3. Tick 3 waits for the next turn.
  let mut driven = DrivenSystem::new(system, drop);
  let DriveTurn::Ready(next) = driven.drive_turn(false) else { panic!("the turn leaves tick 3 for the next turn") };
  assert_eq!(*ran.lock(), ["advances"], "the turn did not step the tick the clock passed during it");
  driven = next;
  assert!(matches!(driven.drive_turn(false), DriveTurn::Idle(_)), "the next turn catches up");
  assert_eq!(*ran.lock(), ["advances", "later"]);
}

#[test]
fn without_a_budget_one_turn_steps_every_elapsed_tick() {
  let mut jumped = Jumped::new(None);
  jumped.take_in_and_jump();
  assert_eq!(drive_until_idle(jumped.system, &jumped.fired), [(false, 1)]);
}

#[test]
fn run_until_idle_fires_every_due_task_whatever_the_budget() {
  let mut jumped = Jumped::new(Some(1));
  jumped.take_in_and_jump();
  jumped.system.run_until_idle();
  assert_eq!(jumped.fired.load(Ordering::SeqCst), 1);
  assert!(!jumped.system.scheduler_is_catching_up());
}

#[test]
fn terminate_and_run_fires_every_due_task_whatever_the_budget() {
  let mut jumped = Jumped::new(Some(1));
  jumped.take_in_and_jump();
  let end = jumped.system.terminate_and_run();
  assert!(end.is_completed());
  assert_eq!(jumped.fired.load(Ordering::SeqCst), 1);
}
