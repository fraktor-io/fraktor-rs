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

//! Drives of a wheel that no thread moves: overdue tasks and two drives at once
//! (#3067).
//!
//! The scheduler of Pekko's test kit is driven by hand and runs the due tasks one
//! after the other in the order of their times
//! (`ExplicitlyTriggeredScheduler.scala:84-91`, 93-108).

use alloc::boxed::Box;
use alloc::string::ToString;
use alloc::vec;
use alloc::vec::Vec;
use core::any::Any;
use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc;
use std::sync::Mutex as StdMutex;
use std::thread;

use super::stale_clock_read_test::{PausedStep, PausingClock};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use crate::kernel::actor::receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting};
use crate::kernel::actor::scheduler::{
  FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{dilated, ChannelBoundary};
use fraktor_actor_kernel_domain::actor::CatchUpTickBudget;
use fraktor_actor_port::Clock;
use fraktor_actor_port::{scheduler::TickOutcome, ExecutionFailure};

const TICK: Duration = Duration::from_millis(10);
const GIVE_UP: Duration = Duration::from_secs(10);
const CALLING_THREAD: &str = "calling-thread";

type Ran = Arc<StdMutex<Vec<&'static str>>>;

fn settings() -> SchedulerSettings {
  SchedulerSettings::new(TICK).with_ticks_per_wheel(32)
}

/// A wheel moved by hand that has caught up with its clock at time 0.
fn wheel(settings: SchedulerSettings) -> (Arc<PausingClock>, Arc<LightArrayRevolverScheduler>) {
  let clock = Arc::new(PausingClock::new());
  let installed = Some(Arc::clone(&clock) as Arc<dyn Clock>);
  let boundary = Arc::new(ChannelBoundary::new());
  let scheduler = Arc::new(LightArrayRevolverScheduler::new_with_clock(settings, boundary, None, installed));
  while scheduler.next_tick() == TickOutcome::Advanced {}
  (clock, scheduler)
}

fn schedule(scheduler: &dyn Scheduler, ticks: u32, name: &'static str, ran: &Ran) {
  let ran = Arc::clone(ran);
  let task = FnSchedulerTask::new(move || ran.lock().expect("lock the names").push(name));
  scheduler.schedule_once(TICK * ticks, Arc::new(task), Arc::new(InlineTaskExecutor::new())).expect("schedule a task");
}

fn names(ran: &Ran) -> Vec<&'static str> {
  ran.lock().expect("lock the names").clone()
}

/// The test's side of a task that is held while it runs.
struct HeldTask {
  begun: mpsc::Receiver<()>,
  end: mpsc::Sender<()>,
}

impl HeldTask {
  /// Returns a task that notes its name when it is let go.
  fn new(name: &'static str, ran: &Ran) -> (Self, Arc<dyn SchedulerTask>) {
    let (begins, begun) = mpsc::channel();
    let (end, ends) = mpsc::channel::<()>();
    let ends = StdMutex::new(ends);
    let ran = Arc::clone(ran);
    let task = FnSchedulerTask::new(move || {
      begins.send(()).expect("the test waits for the task");
      ends.lock().expect("lock the end").recv_timeout(dilated(GIVE_UP)).expect("the test lets the task go");
      ran.lock().expect("lock the names").push(name);
    });
    (Self { begun, end }, Arc::new(task))
  }

  /// Schedules such a task.
  fn schedule(scheduler: &dyn Scheduler, ticks: u32, name: &'static str, ran: &Ran) -> Self {
    let (held, task) = Self::new(name, ran);
    scheduler.schedule_once(TICK * ticks, task, Arc::new(InlineTaskExecutor::new())).expect("schedule a task");
    held
  }

  fn wait_until_it_runs(&self) {
    self.begun.recv_timeout(dilated(GIVE_UP)).expect("the task runs");
  }

  fn let_go(&self) {
    self.end.send(()).expect("the task waits");
  }
}

/// Two calls are held while the wheel passes the ticks of both tasks. The next
/// drive runs them in the order of their times, before the task that comes due
/// after them, and the clock need not move for it.
#[test]
fn overdue_tasks_run_in_the_next_drive_in_the_order_of_their_times() {
  let (clock, scheduler) = wheel(settings());
  let ran = Ran::default();
  schedule(scheduler.as_ref(), 6, "at its tick", &ran);
  let calls = [(3, "due at 3"), (1, "due at 1"), (2, "due at 2")].map(|(ticks, name)| {
    let ran = Arc::clone(&ran);
    PausedStep::start(&clock, &scheduler, 0, move |scheduler| schedule(scheduler, ticks, name, &ran))
  });
  clock.advance(TICK * 5);
  for _ in 0..5 {
    assert_eq!(scheduler.next_tick(), TickOutcome::Advanced);
  }
  assert!(!scheduler.needs_drive());
  calls.into_iter().for_each(PausedStep::finish);

  assert!(names(&ran).is_empty(), "a delay above zero never runs in the call");
  assert!(scheduler.needs_drive(), "a waiting driver has to come at once");
  assert_eq!(scheduler.time_until_next_tick(), Some(Duration::ZERO));
  clock.advance(TICK);
  scheduler.fire_due_tasks(&|| {});
  assert_eq!(names(&ran), ["due at 1", "due at 2", "due at 3", "at its tick"]);
  assert!(!scheduler.needs_drive());
}

#[test]
fn a_budgeted_turn_runs_an_overdue_task() {
  let budget = CatchUpTickBudget::new(1).expect("a positive budget");
  let (clock, scheduler) = wheel(settings().with_catch_up_tick_budget(budget));
  let ran = Ran::default();
  schedule(scheduler.as_ref(), 20, "far", &ran);
  let theirs = Arc::clone(&ran);
  let call = PausedStep::start(&clock, &scheduler, 0, move |scheduler| schedule(scheduler, 1, "overdue", &theirs));
  clock.advance(TICK * 2);
  for _ in 0..2 {
    assert_eq!(scheduler.next_tick(), TickOutcome::Advanced);
  }
  call.finish();
  assert!(names(&ran).is_empty());
  scheduler.fire_due_tasks_in_turn(&|| {});
  assert_eq!(names(&ran), ["overdue"]);
}

/// A budget of ticks counts the ticks of the overdue tasks as well, and the driver
/// comes back for those that a turn leaves.
#[test]
fn a_budgeted_turn_runs_the_overdue_tasks_of_one_tick() {
  let budget = CatchUpTickBudget::new(1).expect("a positive budget");
  let (clock, scheduler) = wheel(settings().with_catch_up_tick_budget(budget));
  let ran = Ran::default();
  schedule(scheduler.as_ref(), 20, "far", &ran);
  let calls = [(3, "due at 3"), (1, "due at 1"), (1, "also due at 1")].map(|(ticks, name)| {
    let ran = Arc::clone(&ran);
    PausedStep::start(&clock, &scheduler, 0, move |scheduler| schedule(scheduler, ticks, name, &ran))
  });
  clock.advance(TICK * 3);
  for _ in 0..3 {
    assert_eq!(scheduler.next_tick(), TickOutcome::Advanced);
  }
  calls.into_iter().for_each(PausedStep::finish);

  assert!(scheduler.is_catching_up());
  scheduler.fire_due_tasks_in_turn(&|| {});
  assert_eq!(names(&ran), ["due at 1", "also due at 1"]);
  assert!(scheduler.is_catching_up(), "the driver runs another turn");
  scheduler.fire_due_tasks_in_turn(&|| {});
  assert_eq!(names(&ran), ["due at 1", "also due at 1", "due at 3"]);
  assert!(!scheduler.is_catching_up());
}

/// Notes its receive timeout, which is due at tick 2.
struct Noting(Ran);

impl Actor for Noting {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(TICK * 2));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.is::<ReceiveTimeout>(), "nobody sends a message");
    context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
    self.0.lock().expect("lock the names").push("timeout at 2");
    Ok(())
  }
}

/// A receive timeout comes due between the ticks of two overdue tasks. The actor runs on
/// the thread that fires it. Pekko keeps all three on one scheduler, which runs them in
/// the order of their times (`ExplicitlyTriggeredScheduler.scala:84-91`, 93-108).
#[test]
fn a_receive_timeout_goes_between_the_overdue_tasks_of_two_ticks() {
  let budget = CatchUpTickBudget::new(1).expect("a positive budget");
  for (drive, settings) in [("whole", settings()), ("budgeted", settings().with_catch_up_tick_budget(budget))] {
    let clock = Arc::new(PausingClock::new());
    let calling_thread = DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread };
    let setup = ActorSystemSetup::empty()
      .with_setup(settings)
      .with_setup(Dispatchers::new(vec![calling_thread]))
      .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
    let mut system = ActorSystem::with_setup("TimeoutBetween", Arc::new(ChannelBoundary::new()), setup);
    let ran = Ran::default();
    let theirs = Arc::clone(&ran);
    system.actor_of(Props::new(move || Noting(Arc::clone(&theirs))).with_dispatcher(CALLING_THREAD));
    system.run_until_idle();

    let calls = [(1, "due at 1"), (3, "due at 3")].map(|(ticks, name)| {
      let (scheduler, ran) = (system.scheduler(), Arc::clone(&ran));
      PausedStep::hold(&clock, 0, move || schedule(scheduler.as_ref(), ticks, name, &ran))
    });
    clock.advance(TICK * 3);
    let scheduler = system.scheduler();
    let wheel = (scheduler.as_ref() as &dyn Any).downcast_ref::<LightArrayRevolverScheduler>().expect("the wheel");
    // The start of the system may have stepped the wheel already.
    while wheel.time_until_next_tick() == Some(Duration::ZERO) {
      assert_eq!(wheel.next_tick(), TickOutcome::Advanced);
    }
    calls.into_iter().for_each(PausedStep::finish);

    if drive == "whole" {
      system.run_until_idle();
    } else {
      for _ in 0..8 {
        system.run_one();
      }
    }
    assert_eq!(names(&ran), ["due at 1", "timeout at 2", "due at 3"], "{drive}");
  }
}

/// A name for the messages of a failed test, and the way to drive the system.
type NamedDrive = (&'static str, fn(&WeakActorSystem));

/// Every way a caller drives the system. The last one is the step that the tick
/// drivers of the adaptors take.
const DRIVES: [NamedDrive; 3] = [
  ("run_until_idle", WeakActorSystem::run_until_idle),
  ("run_one", |system| {
    system.run_one();
  }),
  ("next_tick", |system| {
    let scheduler = system.scheduler();
    let wheel = (scheduler.as_ref() as &dyn Any).downcast_ref::<LightArrayRevolverScheduler>().expect("the wheel");
    while wheel.next_tick() == TickOutcome::Advanced {}
  }),
];

/// One thread runs the task of a tick while another one drives the system. The
/// second one does not run the task of the next tick beside it, and does not wait.
/// The first one goes on with that task.
#[test]
fn two_drives_run_the_tasks_of_two_ticks_one_after_the_other() {
  for (first, drive_first) in DRIVES {
    for (second, drive_second) in DRIVES {
      let clock = Arc::new(PausingClock::new());
      let setup = ActorSystemSetup::empty()
        .with_setup(settings())
        .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
      let mut system = ActorSystem::with_setup("TwoDrives", Arc::new(ChannelBoundary::new()), setup);
      system.run_until_idle();
      let ran = Ran::default();
      let held = HeldTask::schedule(system.scheduler().as_ref(), 1, "tick 1", &ran);
      schedule(system.scheduler().as_ref(), 2, "tick 2", &ran);
      clock.advance(TICK * 2);

      let weak = system.downgrade();
      let driving = thread::spawn(move || drive_first(&weak));
      held.wait_until_it_runs();
      drive_second(&system.downgrade());
      assert!(names(&ran).is_empty(), "{second} ran a task beside {first}");
      held.let_go();
      driving.join().expect("the drive ends");
      assert_eq!(names(&ran), ["tick 1", "tick 2"], "{first} beside {second}");
    }
  }
}

/// The step that sleeps runs a repeat that is due at once. When another drive was
/// turned away meanwhile, the step says that there is more to do, although the clock
/// had not reached the next tick when it looked.
#[test]
fn a_step_goes_on_for_a_drive_that_it_turned_away() {
  let (clock, scheduler) = wheel(settings());
  let ran = Ran::default();
  let (begins, begun) = mpsc::channel();
  let (end, ends) = mpsc::channel::<()>();
  let ends = StdMutex::new(ends);
  let task = FnSchedulerTask::new(move || {
    begins.send(()).expect("the test waits for the task");
    ends.lock().expect("lock the end").recv_timeout(dilated(GIVE_UP)).expect("the test lets the task go");
  });
  let repeat = scheduler
    .schedule_at_fixed_rate(TICK, TICK / 10, Arc::new(task), Arc::new(InlineTaskExecutor::new()))
    .expect("schedule a repeat");
  schedule(scheduler.as_ref(), 2, "tick 2", &ran);
  clock.advance(TICK);
  end.send(()).expect("the first run may end");
  assert_eq!(scheduler.next_tick(), TickOutcome::Advanced);
  begun.recv_timeout(dilated(GIVE_UP)).expect("the first run");

  let theirs = Arc::clone(&scheduler);
  let stepping = thread::spawn(move || theirs.next_tick());
  begun.recv_timeout(dilated(GIVE_UP)).expect("the second run");
  clock.advance(TICK);
  assert_eq!(scheduler.next_tick(), TickOutcome::Sleep(TICK), "the other thread is in its step");
  assert!(!scheduler.needs_drive(), "the other thread goes on");
  assert_eq!(scheduler.time_until_next_tick(), Some(TICK), "a driver need not come back at once");
  assert!(names(&ran).is_empty());
  repeat.cancel();
  end.send(()).expect("the second run may end");
  assert_eq!(stepping.join().expect("the step ends"), TickOutcome::Advanced);
  assert!(scheduler.needs_drive());
  scheduler.fire_due_tasks(&|| {});
  assert_eq!(names(&ran), ["tick 2"]);
}

/// A task that drives its own wheel, as one that waits for a later task does.
#[test]
fn a_task_can_drive_the_wheel_it_runs_on() {
  let (clock, scheduler) = wheel(settings());
  let ran = Ran::default();
  let (inner, seen) = (Arc::downgrade(&scheduler), Arc::clone(&ran));
  let task = FnSchedulerTask::new(move || {
    inner.upgrade().expect("the scheduler").fire_due_tasks(&|| {});
    seen.lock().expect("lock the names").push("tick 1");
  });
  scheduler.schedule_once(TICK, Arc::new(task), Arc::new(InlineTaskExecutor::new())).expect("schedule a task");
  schedule(scheduler.as_ref(), 2, "tick 2", &ran);
  clock.advance(TICK * 2);
  scheduler.fire_due_tasks(&|| {});
  assert_eq!(names(&ran), ["tick 2", "tick 1"]);
}

/// An executor that refuses a task and cannot report it either.
struct BrokenExecutor;

impl TaskExecutor for BrokenExecutor {
  fn execute(&self, _task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    panic!("no task is taken");
  }

  fn report_failure_with_cause(&self, _: Option<&str>, _: &'static str, _: Option<Box<dyn Any + Send>>) {
    panic!("no report is taken");
  }
}

/// A step that unwinds leaves the wheel to the next drive, on any thread, with the
/// tasks of its tick that did not run.
#[test]
fn a_step_that_unwinds_does_not_keep_the_wheel() {
  let (clock, scheduler) = wheel(settings());
  let ran = Ran::default();
  let task = Arc::new(FnSchedulerTask::new(|| {}));
  scheduler.schedule_once(TICK, task, Arc::new(BrokenExecutor)).expect("schedule a task");
  schedule(scheduler.as_ref(), 1, "tick 1", &ran);
  schedule(scheduler.as_ref(), 2, "tick 2", &ran);
  clock.advance(TICK * 2);
  let theirs = Arc::clone(&scheduler);
  thread::spawn(move || {
    catch_unwind(AssertUnwindSafe(|| theirs.next_tick())).expect_err("the step unwinds");
  })
  .join()
  .expect("the drive ends");
  assert!(names(&ran).is_empty());
  scheduler.fire_due_tasks(&|| {});
  assert_eq!(names(&ran), ["tick 1", "tick 2"]);
}

/// A budgeted turn that has caught up runs a task that is booked for now. Another drive
/// comes for a second one meanwhile and is turned away, so the turn runs that as well,
/// although the clock stands.
#[test]
fn a_budgeted_turn_goes_on_for_a_drive_that_it_turned_away() {
  let budget = CatchUpTickBudget::new(1).expect("a positive budget");
  let (clock, scheduler) = wheel(settings().with_catch_up_tick_budget(budget));
  let ran = Ran::default();
  let book = |task: Arc<dyn SchedulerTask>| {
    let now = clock.monotonic();
    let due = scheduler.due_time(now, now).expect("a near time");
    scheduler.schedule_at(due, task, Arc::new(InlineTaskExecutor::new())).expect("book a task");
  };
  schedule(scheduler.as_ref(), 1, "tick 1", &ran);
  let (held, task) = HeldTask::new("first", &ran);
  book(task);

  let theirs = Arc::clone(&scheduler);
  let driving = thread::spawn(move || theirs.fire_due_tasks_in_turn(&|| {}));
  held.wait_until_it_runs();
  let seen = Arc::clone(&ran);
  book(Arc::new(FnSchedulerTask::new(move || seen.lock().expect("lock the names").push("second"))));
  scheduler.fire_due_tasks_in_turn(&|| {});
  assert!(names(&ran).is_empty(), "the other thread is in its step");
  held.let_go();
  driving.join().expect("the turn ends");
  assert_eq!(names(&ran), ["first", "second"]);
}

/// An executor that refuses a task, and whose report ends in a panic of its own.
struct BrokenReport<F>(F);

impl<F: Fn() + Send + Sync> TaskExecutor for BrokenReport<F> {
  fn execute(&self, _task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    panic!("no task is taken");
  }

  fn report_failure_with_cause(&self, _: Option<&str>, _: &'static str, _: Option<Box<dyn Any + Send>>) {
    (self.0)();
    panic!("no report is taken");
  }
}

/// The report of a failure moves the wheel on before the step unwinds, and a call files
/// a task that is overdue by then. The rest of the step keeps its tick, so it still goes
/// before the task of a later one.
#[test]
fn the_rest_of_a_step_keeps_its_tick_when_the_wheel_moves_before_it_unwinds() {
  let (clock, scheduler) = wheel(settings());
  let ran = Ran::default();
  let call = Arc::new(StdMutex::new(None::<PausedStep<()>>));
  let (held, inner) = (Arc::clone(&call), Arc::downgrade(&scheduler));
  let broken = BrokenReport(move || {
    let scheduler = inner.upgrade().expect("the scheduler");
    for _ in 0..2 {
      assert_eq!(scheduler.next_tick(), TickOutcome::Advanced);
    }
    held.lock().expect("lock the call").take().expect("one report").finish();
  });
  scheduler.schedule_once(TICK, Arc::new(FnSchedulerTask::new(|| {})), Arc::new(broken)).expect("schedule a task");
  schedule(scheduler.as_ref(), 1, "due at 1", &ran);
  let theirs = Arc::clone(&ran);
  let late = PausedStep::start(&clock, &scheduler, 0, move |scheduler| schedule(scheduler, 2, "due at 2", &theirs));
  *call.lock().expect("lock the call") = Some(late);
  clock.advance(TICK * 3);
  catch_unwind(AssertUnwindSafe(|| scheduler.next_tick())).expect_err("the step unwinds");
  assert!(names(&ran).is_empty());
  scheduler.fire_due_tasks(&|| {});
  assert_eq!(names(&ran), ["due at 1", "due at 2"]);
}
