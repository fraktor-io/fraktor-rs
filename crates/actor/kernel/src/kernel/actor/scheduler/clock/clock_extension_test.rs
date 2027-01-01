// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Checks what `createExtension` of `Clock.scala:36-50` makes of the setting, on a real system.
//!
//! Pekko has no test of its own for this object; `ScheduledClockSpec` makes its clocks itself.
//! The test moves the real clock by hand and drives the system.

use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;

use fraktor_actor_port::Clock as RealTime;

use super::ClockExtension;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::extension::{ExtensionError, ExtensionId};
use crate::kernel::actor::scheduler::clock::{ClockExtensionId, ScheduledClockInterval};
use crate::kernel::actor::scheduler::{
  AlreadyCancelled, Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup, SchedulerSetup};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{ChannelBoundary, SilentBoundary};
use crate::kernel::timing::clock::Clock;

const SECOND: Duration = Duration::from_secs(1);
const SECOND_NANOS: i64 = 1_000_000_000;

/// `System.nanoTime`, which the test moves.
#[derive(Default)]
struct HandClock(AtomicU64);

impl HandClock {
  fn advance(&self, by: Duration) {
    self.0.fetch_add(u64::try_from(by.as_nanos()).expect("the time fits"), Ordering::SeqCst);
  }
}

impl RealTime for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

fn start(interval: Option<Duration>) -> (Arc<HandClock>, ActorSystem) {
  let real_time = Arc::new(HandClock::default());
  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::<HandClock>::clone(&real_time)));
  let setup = match interval {
    | Some(interval) => setup.with_setup(ScheduledClockInterval::new(interval)),
    | None => setup,
  };
  (real_time, ActorSystem::with_setup("ClockExtension", Arc::new(ChannelBoundary::new()), setup))
}

fn clock_of(system: &ActorSystem) -> Arc<ClockExtension> {
  ClockExtension::get(&system.downgrade()).expect("the system has a clock")
}

fn end(mut system: ActorSystem) {
  drop(system.terminate());
  system.run_until_idle();
  assert!(system.is_terminated());
}

#[test]
fn the_default_interval_is_that_of_the_reference_configuration() {
  assert_eq!(ScheduledClockInterval::default().duration(), SECOND);
}

#[test]
fn an_interval_of_zero_reads_the_real_time_at_every_call() {
  let (real_time, system) = start(Some(Duration::ZERO));
  let clock = clock_of(&system);

  real_time.advance(Duration::from_nanos(7));
  assert_eq!([clock.current_time(), clock.current_time()], [7, 7]);
  real_time.advance(Duration::from_nanos(3));
  assert_eq!(clock.current_time(), 10);
  assert_eq!(clock.earlier_time(Duration::from_nanos(4)), 6);
  end(system);
}

#[test]
fn an_interval_below_one_millisecond_is_zero() {
  let (real_time, system) = start(Some(Duration::from_nanos(999_999)));
  let clock = clock_of(&system);

  real_time.advance(Duration::from_nanos(7));
  assert_eq!([clock.current_time(), clock.current_time()], [7, 7]);
  end(system);
}

#[test]
fn without_a_setting_the_clock_counts_and_is_updated_once_a_second() {
  let (real_time, mut system) = start(None);
  let clock = clock_of(&system);

  real_time.advance(SECOND / 2);
  system.run_until_idle();
  assert_eq!([clock.current_time(), clock.current_time()], [1, 2], "no update is due");

  real_time.advance(SECOND);
  system.run_until_idle();
  assert_eq!(clock.earlier_time(Duration::ZERO), 3 * SECOND_NANOS / 2, "the update takes the real time");
  assert_eq!(clock.current_time(), 3 * SECOND_NANOS / 2 + 1);
  assert_eq!(clock.earlier_time(SECOND), SECOND_NANOS / 2 + 1);
  end(system);
}

#[test]
fn the_interval_of_the_setup_sets_the_updates() {
  let (real_time, mut system) = start(Some(Duration::from_millis(100)));
  let clock = clock_of(&system);

  real_time.advance(Duration::from_millis(200));
  system.run_until_idle();
  assert_eq!(clock.earlier_time(Duration::ZERO), 200_000_000);
  end(system);
}

#[test]
fn every_caller_gets_the_same_clock() {
  let (_, mut system) = start(None);
  let clock = clock_of(&system);

  assert!(Arc::ptr_eq(&clock, &clock_of(&system)));
  assert!(Arc::ptr_eq(&clock, &ClockExtensionId.get(&mut system).expect("the system has a clock")));
  end(system);
}

#[test]
fn the_updates_end_with_the_system() {
  let (real_time, mut system) = start(None);
  let clock = clock_of(&system);
  drop(system.terminate());
  system.run_until_idle();
  assert!(system.is_terminated());
  let last = clock.earlier_time(Duration::ZERO);

  real_time.advance(10 * SECOND);
  system.run_until_idle();
  assert_eq!(clock.current_time(), last + 1, "only the calls move the clock");
}

#[test]
fn a_system_that_has_ended_gives_no_clock() {
  let (_, mut system) = start(None);
  drop(system.terminate());
  system.run_until_idle();

  let refused = ClockExtension::get(&system.downgrade()).err().expect("the scheduler is closed");
  assert_eq!(refused.cause_name(), "SchedulerShutDown");
  let again = ClockExtension::get(&system.downgrade()).err();
  assert_eq!(again, Some(refused), "the system keeps the failure");
}

#[test]
fn an_interval_that_the_scheduler_cannot_wait_gives_no_clock() {
  let (_, system) = start(Some(Duration::from_secs(1_000 * 24 * 60 * 60)));

  let refused = ClockExtension::get(&system.downgrade()).err().expect("the interval is too long");
  assert_eq!(refused.cause_name(), "DelayTooLong");
  end(system);
}

/// A scheduler of the user that takes no task that repeats.
struct RefusingScheduler;

impl Scheduler for RefusingScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(Arc::new(AlreadyCancelled))
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::TaskRefused("no thread".into()))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::TaskRefused("no thread".into()))
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

/// A system starts without a clock when the user gives it a scheduler.
#[test]
fn a_scheduler_of_the_user_may_refuse_the_clock() {
  let scheduler = SchedulerSetup::new(|_, _, _| Arc::new(RefusingScheduler) as Arc<dyn Scheduler>);
  let no_clock = ActorSystemSetup::empty().with_setup(scheduler);
  let hand_clock = no_clock.clone().with_setup(ClockSetup::new(Arc::new(HandClock::default())));
  for (setup, cause) in [(no_clock, "MissingMonotonicClock"), (hand_clock, "TaskRefused")] {
    let system = ActorSystem::with_setup("RefusedClock", Arc::new(SilentBoundary), setup);
    let refused: Option<ExtensionError> = ClockExtension::get(&system.downgrade()).err();
    assert_eq!(refused.expect("the system has no clock").cause_name(), cause);
  }
}

#[test]
fn the_clock_goes_with_its_system() {
  for terminated in [true, false] {
    let (real_time, system) = start(None);
    let clock = Arc::downgrade(&clock_of(&system));
    if terminated {
      end(system);
    } else {
      drop(system);
    }
    assert!(clock.upgrade().is_none(), "terminated first: {terminated}");
    assert_eq!(Arc::strong_count(&real_time), 1, "terminated first: {terminated}");
  }
}
