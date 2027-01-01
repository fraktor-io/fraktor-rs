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

//! What a round of a repeating reservation costs, and when its task goes.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, ScheduleError, Scheduler,
  SchedulerTask,
};
use fraktor_actor_port::scheduler::{SchedulerTick, TickOutcome};
use fraktor_actor_port::Clock;

use super::harness::allocated_bytes;

const TICK: Duration = Duration::from_millis(10);

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

/// A scheduler that the test moves, and a task that counts its rounds.
struct Rounds {
  clock: Arc<ManualClock>,
  scheduler: LightArrayRevolverScheduler,
  rounds: Arc<AtomicUsize>,
}

type Reserve = fn(&LightArrayRevolverScheduler, Arc<dyn SchedulerTask>) -> Result<Arc<dyn Cancellable>, ScheduleError>;

/// The two kinds of a repeating reservation, with a round every tick.
const REPEATING: [Reserve; 2] = [
  |scheduler, task| scheduler.schedule_with_fixed_delay(TICK, TICK, task, Arc::new(InlineTaskExecutor::new())),
  |scheduler, task| scheduler.schedule_at_fixed_rate(TICK, TICK, task, Arc::new(InlineTaskExecutor::new())),
];

impl Rounds {
  fn new() -> Self {
    let clock = Arc::new(ManualClock::default());
    let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), clock.clone());
    let rounds = Self { clock, scheduler, rounds: Arc::default() };
    rounds.drain();
    rounds
  }

  fn task(&self) -> impl Fn() + Send + Sync + 'static {
    let rounds = self.rounds.clone();
    move || {
      rounds.fetch_add(1, Ordering::SeqCst);
    }
  }

  fn drain(&self) {
    while self.scheduler.next_tick() == TickOutcome::Advanced {}
  }

  fn tick(&self) {
    *self.clock.0.lock().unwrap() += TICK;
    self.drain();
  }

  fn count(&self) -> usize {
    self.rounds.load(Ordering::SeqCst)
  }
}

/// A round books the task it has, as Pekko's `schedule(executor, this, …)` does
/// (`LightArrayRevolverScheduler.scala:157`). So it takes the memory that the
/// reservation of any task takes, and none for a task of its own.
#[test]
fn a_round_of_a_repeating_reservation_makes_no_task() {
  let once = {
    let rounds = Rounds::new();
    let task: Arc<dyn SchedulerTask> = Arc::new(FnSchedulerTask::new(rounds.task()));
    let executor = Arc::new(InlineTaskExecutor::new());
    let round = || {
      let reserved = rounds.scheduler.schedule_once(TICK, Arc::clone(&task), executor.clone());
      drop(reserved.expect("the scheduler is open"));
      rounds.tick();
      rounds.tick();
    };
    (0..2000).for_each(|_| round());
    allocated_bytes(round)
  };
  for reserve in REPEATING {
    let rounds = Rounds::new();
    drop(reserve(&rounds.scheduler, Arc::new(FnSchedulerTask::new(rounds.task()))).expect("the scheduler is open"));
    (0..2000).for_each(|_| rounds.tick());
    let before = rounds.count();
    let bytes = allocated_bytes(|| (0..10).for_each(|_| rounds.tick()));
    let ran = rounds.count() - before;
    assert!(ran > 1, "the task repeats");
    assert_eq!(bytes, ran * once);
  }
}

#[test]
fn a_repeating_task_goes_with_its_reservation() {
  let ends: [fn(&Rounds, &dyn Cancellable); 2] =
    [|_, reserved| assert!(reserved.cancel()), |rounds, _| assert_eq!(rounds.scheduler.close(), Ok(()))];
  for reserve in REPEATING {
    for end in ends {
      let rounds = Rounds::new();
      let task = Arc::new(FnSchedulerTask::new(rounds.task()));
      let kept = Arc::downgrade(&task);
      let reserved = reserve(&rounds.scheduler, task).expect("the scheduler is open");
      (0..5).for_each(|_| rounds.tick());
      let before = rounds.count();
      assert!(before > 1, "the task repeats");
      assert!(kept.upgrade().is_some(), "the next round has the task");

      end(&rounds, reserved.as_ref());
      (0..5).for_each(|_| rounds.tick());

      assert_eq!(rounds.count(), before, "no round comes after the end");
      assert!(kept.upgrade().is_none(), "nobody keeps the task");
    }
  }
}

/// `close` runs a waiting round of a task that runs on close, and that round
/// books no other (`LightArrayRevolverScheduler.scala:188-206`).
#[test]
fn close_runs_one_more_round_of_a_repeating_task_that_runs_on_close() {
  for reserve in REPEATING {
    let rounds = Rounds::new();
    let task = Arc::new(FnSchedulerTask::run_on_close(rounds.task()));
    let kept = Arc::downgrade(&task);
    drop(reserve(&rounds.scheduler, task).expect("the scheduler is open"));
    (0..5).for_each(|_| rounds.tick());
    let before = rounds.count();

    assert_eq!(rounds.scheduler.close(), Ok(()));

    assert_eq!(rounds.count(), before + 1);
    assert!(kept.upgrade().is_none(), "nobody keeps the task");
  }
}
