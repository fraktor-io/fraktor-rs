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

//! Unit tests for [`SystemDriver`] lifecycle, mutual exclusion, forced-release
//! wakeup, and catch-up tick budget stepping.

use alloc::vec::Vec;
use core::time::Duration;

use fraktor_actor_domain::actor::CatchUpTickBudget;
use fraktor_actor_port::{Clock, WakeSignal};
use portable_atomic::{AtomicU64, AtomicUsize, Ordering};
use spin::Mutex;

use super::{DriveEnd, DriveStep, DriverAttachError, SystemDriver};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, TaskExecutor};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Kill, Props};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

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

struct CountingSignal {
  notifies: AtomicUsize,
}

impl CountingSignal {
  fn new() -> Self {
    Self { notifies: AtomicUsize::new(0) }
  }

  fn take(&self) -> usize {
    self.notifies.swap(0, Ordering::AcqRel)
  }
}

impl WakeSignal for CountingSignal {
  fn notify(&self) {
    self.notifies.fetch_add(1, Ordering::AcqRel);
  }

  fn wait(&self, _max: Duration) -> bool {
    false
  }
}

struct SignalledBoundary {
  signal: Arc<CountingSignal>,
}

impl SignalledBoundary {
  fn new() -> (Arc<Self>, Arc<CountingSignal>) {
    let signal = Arc::new(CountingSignal::new());
    let boundary = Arc::new(Self { signal: Arc::clone(&signal) });
    (boundary, signal)
  }
}

impl ShardBoundary for SignalledBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }

  fn may_block_caller(&self) -> bool {
    false
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(Arc::clone(&self.signal) as Arc<dyn WakeSignal>)
  }

  fn close(&self) {}
}

struct NoopActor;

impl Actor for NoopActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn attach_accepts_one_driver_and_refuses_manual_drive_while_attached() {
  let (boundary, _signal) = SignalledBoundary::new();
  let mut system = ActorSystem::new("DriverAttach", boundary);
  let weak = system.downgrade();

  let driver = SystemDriver::attach(&system).expect("first attach succeeds");
  assert_eq!(SystemDriver::attach(&system).expect_err("second attach fails"), DriverAttachError::AlreadyAttached);
  assert!(system.run_one_checked().is_err(), "run_one_checked refuses attached driver");
  assert!(system.run_until_idle_checked().is_err(), "run_until_idle_checked refuses attached driver");
  assert!(weak.run_one_checked().is_err(), "weak run_one_checked refuses attached driver");
  assert!(weak.run_until_idle_checked().is_err(), "weak run_until_idle_checked refuses attached driver");

  drop(driver);
  assert!(system.run_one_checked().is_ok(), "manual drive works again after driver detaches");
  let _reattached = SystemDriver::attach(&system).expect("attach succeeds again after detach");
}

#[test]
fn dropping_owner_hands_termination_to_attached_driver_and_completes_when_driven() {
  let (boundary, signal) = SignalledBoundary::new();
  let mut system = ActorSystem::new("DriverHandOver", boundary);
  let _actor = system.actor_of(Props::new(|| NoopActor));
  let end = system.when_terminated();
  let mut driver = SystemDriver::attach(&system).expect("attach succeeds");

  while matches!(driver.step(), DriveStep::Ready) {}
  signal.take();

  drop(system);
  assert!(signal.take() > 0, "handing termination to an attached driver wakes its signal");

  let outcome = loop {
    match driver.step() {
      | DriveStep::Ready | DriveStep::Idle(_) => {},
      | DriveStep::Finished(end_reason) => break end_reason,
    }
  };
  assert!(matches!(outcome, DriveEnd::Terminated(_)));
  assert!(end.is_completed());
}

#[test]
fn dropping_driver_after_owner_settles_remaining_termination_without_stranding() {
  let (boundary, _signal) = SignalledBoundary::new();
  let mut system = ActorSystem::new("DriverLeavesAfterOwner", boundary);
  let _actor = system.actor_of(Props::new(|| NoopActor));
  let weak = system.downgrade();
  let end = system.when_terminated();
  let driver = SystemDriver::attach(&system).expect("attach succeeds");

  drop(system);
  assert!(weak.upgrade_optional().is_some(), "system stays alive while attached driver holds handoff");
  drop(driver);
  assert!(weak.upgrade_optional().is_none(), "leaving driver settles and releases the system");
  assert!(end.is_completed(), "termination completes cleanly when driver settles ready work");
}

#[test]
fn root_guardian_failure_leaves_when_terminated_open_and_forced_release_wakes_driver() {
  let (boundary, signal) = SignalledBoundary::new();
  let system = ActorSystem::new("DriverRootFailure", boundary);
  let end = system.when_terminated();
  let mut driver = SystemDriver::attach(&system).expect("attach succeeds");

  system.resolve_actor_ref(&system.guardian().path().parent()).tell(Kill, system.dead_letters());
  loop {
    match driver.step() {
      | DriveStep::Ready => {},
      | DriveStep::Idle(_) => break,
      | DriveStep::Finished(unexpected) => panic!("driver finished before owner dropped: {unexpected:?}"),
    }
  }
  assert!(!end.is_completed(), "root guardian failure leaves when_terminated open");
  signal.take();

  drop(system);
  assert!(signal.take() > 0, "forced release raises the wake signal even when boundary::close does not");
  assert_eq!(driver.step(), DriveStep::Finished(DriveEnd::Released));
  assert!(!end.is_completed(), "when_terminated stays open after root guardian failure and forced release");
}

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
      ActorSystemSetup::empty().with_setup(settings).with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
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

  fn take_in_and_jump(&mut self) {
    assert!(!self.system.run_one(), "the first turn delivers nothing");
    assert_eq!(self.fired.load(Ordering::SeqCst), 0);
    self.clock.advance(TICK * 20);
  }
}

fn drive_until_idle(system: &ActorSystem, fired: &AtomicUsize) -> Vec<(bool, usize)> {
  let mut turns = Vec::new();
  let mut driver = SystemDriver::attach(system).expect("attach driver");
  loop {
    assert!(turns.len() < 20, "the driver goes idle: {turns:?}");
    match driver.step() {
      | DriveStep::Ready => turns.push((true, fired.load(Ordering::SeqCst))),
      | DriveStep::Idle(_) => {
        turns.push((false, fired.load(Ordering::SeqCst)));
        return turns;
      },
      | DriveStep::Finished(_) => panic!("the system does not terminate"),
    }
  }
}

#[test]
fn a_budgeted_turn_stops_at_the_budget_and_the_next_turn_goes_on_without_a_wake() {
  let mut jumped = Jumped::new(Some(4));
  jumped.take_in_and_jump();
  assert_eq!(drive_until_idle(&jumped.system, &jumped.fired), [(true, 0), (true, 0), (false, 1)]);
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
  let ran = Arc::new(Mutex::new(Vec::new()));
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
  let mut driver = SystemDriver::attach(&system).expect("attach driver");
  assert_eq!(driver.step(), DriveStep::Ready, "the turn leaves tick 3 for the next turn");
  assert_eq!(*ran.lock(), ["advances"], "the turn did not step the tick the clock passed during it");
  assert!(matches!(driver.step(), DriveStep::Idle(_)), "the next turn catches up");
  assert_eq!(*ran.lock(), ["advances", "later"]);
}

#[test]
fn without_a_budget_one_turn_steps_every_elapsed_tick() {
  let mut jumped = Jumped::new(None);
  jumped.take_in_and_jump();
  assert_eq!(drive_until_idle(&jumped.system, &jumped.fired), [(false, 1)]);
}

#[test]
fn run_until_idle_fires_every_due_task_whatever_the_budget() {
  let mut jumped = Jumped::new(Some(1));
  jumped.take_in_and_jump();
  jumped.system.run_until_idle();
  assert_eq!(jumped.fired.load(Ordering::SeqCst), 1);
  let mut driver = SystemDriver::attach(&jumped.system).expect("attach driver");
  assert!(matches!(driver.step(), DriveStep::Idle(_)));
}

#[test]
fn terminate_and_run_fires_every_due_task_whatever_the_budget() {
  let mut jumped = Jumped::new(Some(1));
  jumped.take_in_and_jump();
  let end = jumped.system.terminate_and_run();
  assert!(end.is_completed());
  assert_eq!(jumped.fired.load(Ordering::SeqCst), 1);
}
