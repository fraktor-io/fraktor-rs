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

//! Exclusion between a [`SystemDriver`] and the turns that a caller takes: a
//! blocking wait, `terminate_and_run` and `try_run_one`.

use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread;

use fraktor_actor_port::Clock;
use portable_atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use spin::Mutex;

use super::{DriveEnd, DriveStep, DriverAttachError, SystemDriver};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{dilated, ChannelBoundary};

/// How long one side waits at most for the other, so a failure never hangs.
const LIMIT: Duration = Duration::from_secs(5);
const TICK: Duration = Duration::from_millis(10);
/// More turns than any test here needs.
const MAX_TURNS: usize = 256;

/// The place inside a turn where the turn stands still.
struct TurnStop {
  entered: Sender<()>,
  leave: Mutex<Receiver<()>>,
}

impl TurnStop {
  fn hold(&self) {
    self.entered.send(()).expect("the other thread waits for the turn");
    self.leave.lock().recv_timeout(dilated(LIMIT)).expect("the other thread lets the turn go on");
  }
}

/// The other thread's side of a [`TurnStop`].
struct TurnWatch {
  entered: Receiver<()>,
  leave: Sender<()>,
}

impl TurnWatch {
  /// Attaches a driver while the turn stands still, drops the driver that a
  /// wrong answer hands out, and lets the turn go on.
  fn attach_in_the_turn(self, system: &ActorSystem) -> Result<(), DriverAttachError> {
    self.entered.recv_timeout(dilated(LIMIT)).expect("the turn comes to its stop");
    let answer = SystemDriver::attach(system).map(drop);
    self.leave.send(()).expect("the turn waits at its stop");
    answer
  }
}

fn turn_stop() -> (Arc<TurnStop>, TurnWatch) {
  let ((entered, has_entered), (may_leave, leave)) = (channel(), channel());
  (Arc::new(TurnStop { entered, leave: Mutex::new(leave) }), TurnWatch { entered: has_entered, leave: may_leave })
}

/// Stops the turn that delivers a message to it, and then answers.
struct HoldingActor {
  stop: Arc<TurnStop>,
}

impl Actor for HoldingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.stop.hold();
    let sender = context.sender();
    context.tell(&sender, "answer");
    Ok(())
  }
}

struct CountingActor {
  received: Arc<AtomicUsize>,
}

impl Actor for CountingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.received.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// A system with a message on its way to an actor that counts what it receives.
fn system_with_a_pending_message(name: &str) -> (ActorSystem, Arc<AtomicUsize>) {
  let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
  let received = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&received);
  let target = system.actor_of(Props::new(move || CountingActor { received: Arc::clone(&counted) }));
  system.run_until_idle();
  target.tell("ping", system.dead_letters());
  (system, received)
}

/// Time that a test moves by hand, and that panics while `fails` is set.
#[derive(Default)]
struct TestClock {
  nanos: AtomicU64,
  fails: AtomicBool,
}

impl Clock for TestClock {
  fn monotonic(&self) -> Duration {
    assert!(!self.fails.load(Ordering::SeqCst), "the clock fails");
    Duration::from_nanos(self.nanos.load(Ordering::SeqCst))
  }
}

fn system_on_a_test_clock(name: &str) -> (ActorSystem, Arc<TestClock>) {
  let clock = Arc::new(TestClock::default());
  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
  (ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup), clock)
}

#[test]
fn a_driver_cannot_attach_while_a_blocking_wait_delivers_a_message() {
  let mut system = ActorSystem::new("AttachInWaitTurn", Arc::new(ChannelBoundary::new()));
  let (stop, watch) = turn_stop();
  let target = system.actor_of(Props::new(move || HoldingActor { stop: Arc::clone(&stop) }));
  system.run_until_idle();
  target.tell("ping", system.dead_letters());
  let waiter = system.downgrade();

  let attached = thread::scope(|scope| {
    let attach = scope.spawn(|| watch.attach_in_the_turn(&system));
    assert!(waiter.step_while_waiting(), "the wait delivers the message");
    attach.join().expect("the attaching thread ends")
  });

  assert_eq!(attached, Err(DriverAttachError::ManualDriveInProgress));
  assert!(SystemDriver::attach(&system).is_ok(), "the turn is over, so a driver can attach");
}

#[cfg(feature = "blocking-api")]
#[test]
fn a_driver_cannot_attach_in_the_turn_of_a_blocking_ask() {
  use crate::kernel::timing::timeout::Timeout;

  // The wait spans a turn that may stand still for the whole `LIMIT`.
  let limit = dilated(LIMIT * 3);
  let mut system = ActorSystem::new("AttachInAskTurn", Arc::new(ChannelBoundary::new()));
  let (stop, watch) = turn_stop();
  let target = system.actor_of(Props::new(move || HoldingActor { stop: Arc::clone(&stop) }));
  system.run_until_idle();
  system.attach_wait_driver();
  let ask = target.ask_with_timeout("question", Timeout::new(limit));

  let attached = thread::scope(|scope| {
    let attach = scope.spawn(|| watch.attach_in_the_turn(&system));
    assert!(ask.try_await_result(limit).is_ok(), "the wait drives the actor to its answer");
    attach.join().expect("the attaching thread ends")
  });

  assert_eq!(attached, Err(DriverAttachError::ManualDriveInProgress));
  assert!(SystemDriver::attach(&system).is_ok(), "the turn is over, so a driver can attach");
}

#[test]
fn a_driver_cannot_attach_while_a_blocking_wait_runs_scheduler_work() {
  let (system, clock) = system_on_a_test_clock("AttachInWaitTurnTimers");
  let (stop, watch) = turn_stop();
  let task = Arc::new(FnSchedulerTask::new(move || stop.hold()));
  system.scheduler().schedule_once(TICK, task, Arc::new(InlineTaskExecutor::new())).expect("schedule the task");
  clock.nanos.store((TICK * 4).as_nanos() as u64, Ordering::SeqCst);
  let waiter = system.downgrade();

  let attached = thread::scope(|scope| {
    let attach = scope.spawn(|| watch.attach_in_the_turn(&system));
    waiter.step_while_waiting();
    attach.join().expect("the attaching thread ends")
  });

  assert_eq!(attached, Err(DriverAttachError::ManualDriveInProgress));
  assert!(SystemDriver::attach(&system).is_ok(), "the turn is over, so a driver can attach");
}

#[test]
fn a_blocking_wait_leaves_the_work_to_an_attached_driver() {
  let (system, received) = system_with_a_pending_message("WaitWithDriver");
  let driver = SystemDriver::attach(&system).expect("attach driver");

  assert!(!system.downgrade().step_while_waiting());
  assert_eq!(received.load(Ordering::SeqCst), 0, "the message waits for the driver");

  drop(driver);
  let turns = (0..MAX_TURNS).take_while(|_| system.downgrade().step_while_waiting()).count();
  assert!(turns < MAX_TURNS, "the wait runs out of work");
  assert_eq!(received.load(Ordering::SeqCst), 1, "the wait drives again once the driver is gone");
}

#[test]
fn a_blocking_wait_that_unwinds_lets_a_driver_attach() {
  let (system, clock) = system_on_a_test_clock("AttachAfterUnwind");
  let task = Arc::new(FnSchedulerTask::new(|| {}));
  system.scheduler().schedule_once(TICK, task, Arc::new(InlineTaskExecutor::new())).expect("schedule the task");
  let waiter = system.downgrade();

  clock.fails.store(true, Ordering::SeqCst);
  let turn = catch_unwind(AssertUnwindSafe(|| waiter.step_while_waiting()));
  clock.fails.store(false, Ordering::SeqCst);

  assert!(turn.is_err(), "the failure of the clock leaves the turn");
  assert!(SystemDriver::attach(&system).is_ok(), "the turn is over, so a driver can attach");
}

#[test]
fn a_driver_cannot_attach_while_terminate_and_run_drives() {
  let mut system = ActorSystem::new("AttachInTerminateAndRun", Arc::new(ChannelBoundary::new()));
  let (stop, watch) = turn_stop();
  system.register_on_termination(move || stop.hold()).expect("register the callback");
  // `terminate_and_run` borrows the system, so the other thread holds a view.
  let view = system.downgrade().cached_adapter(|view| view).expect("a view of the system");

  let attached = thread::scope(|scope| {
    let attach = scope.spawn(|| watch.attach_in_the_turn(&view));
    assert!(system.terminate_and_run().is_completed());
    attach.join().expect("the attaching thread ends")
  });

  assert_eq!(attached, Err(DriverAttachError::ManualDriveInProgress));
}

#[test]
fn terminate_and_run_leaves_the_end_to_an_attached_driver() {
  let (mut system, received) = system_with_a_pending_message("TerminateWithDriver");
  let mut driver = SystemDriver::attach(&system).expect("attach driver");

  let end = system.terminate_and_run();
  assert!(!end.is_completed(), "the driver has the rest of the end");
  assert_eq!(received.load(Ordering::SeqCst), 0);

  let finished = (0..MAX_TURNS).any(|_| matches!(driver.step(), DriveStep::Finished(DriveEnd::Terminated(_))));
  assert!(finished && end.is_completed(), "the driver finishes the end");
}

#[cfg(feature = "test-support")]
#[test]
fn a_driver_cannot_attach_in_the_turn_of_try_run_one() {
  let mut system = ActorSystem::new("AttachInTryRunOne", Arc::new(ChannelBoundary::new()));
  let (stop, watch) = turn_stop();
  let target = system.actor_of(Props::new(move || HoldingActor { stop: Arc::clone(&stop) }));
  system.run_until_idle();
  target.tell("ping", system.dead_letters());
  let stepper = system.downgrade();

  let attached = thread::scope(|scope| {
    let attach = scope.spawn(|| watch.attach_in_the_turn(&system));
    assert_eq!(stepper.try_run_one(), Some(true));
    attach.join().expect("the attaching thread ends")
  });

  assert_eq!(attached, Err(DriverAttachError::ManualDriveInProgress));
}

#[cfg(feature = "test-support")]
#[test]
fn try_run_one_leaves_the_work_to_an_attached_driver() {
  let (mut system, received) = system_with_a_pending_message("TryRunOneWithDriver");
  let driver = SystemDriver::attach(&system).expect("attach driver");
  assert_eq!(system.try_run_one(), None);
  assert_eq!(system.downgrade().try_run_one(), None);
  assert_eq!(received.load(Ordering::SeqCst), 0);

  drop(driver);
  assert_eq!(system.try_run_one(), Some(true));
  assert_eq!(received.load(Ordering::SeqCst), 1);
}
