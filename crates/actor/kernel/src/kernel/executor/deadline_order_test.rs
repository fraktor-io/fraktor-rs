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

//! In Pekko a receive timeout is a task of the one scheduler
//! (`ReceiveTimeout.scala:74-78`), so it runs in the order of the deadlines.
//! The executor still keeps receive timeouts in a table beside the wheel (#36).
//! The tests here look at the table while the wheel is behind the clock.

use alloc::string::ToString;
use alloc::vec;
use alloc::vec::Vec;
use core::time::Duration;

use fraktor_actor_kernel_domain::actor::CatchUpTickBudget;
use fraktor_actor_port::Clock;
use portable_atomic::{AtomicU32, AtomicUsize, Ordering};
use spin::Mutex;

use super::pooled_ticket_test::{executor_with, pooled_executor, Counter, HeldPool};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting};
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, Scheduler};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{at_every_place, step_by_step, ChannelBoundary, SectionLocks, StdLockFactory};

const TICK: Duration = Duration::from_millis(10);
const CALLING_THREAD: &str = "calling-thread";

/// A clock that stands still until a test moves it.
#[derive(Clone, Default)]
struct TickClock(Arc<AtomicU32>);

impl TickClock {
  fn advance(&self, ticks: u32) {
    self.0.fetch_add(ticks, Ordering::SeqCst);
  }
}

impl Clock for TickClock {
  fn monotonic(&self) -> Duration {
    TICK * self.0.load(Ordering::SeqCst)
  }
}

/// What ran, each named by the tick it was due at.
type Ran = Arc<Mutex<Vec<u32>>>;

/// Notes each number it receives, and `timeout` once that many ticks have
/// passed without a message.
struct Noting {
  timeout: u32,
  ran: Ran,
}

impl Noting {
  fn props(timeout: u32, ran: &Ran) -> Props {
    let ran = Arc::clone(ran);
    Props::new(move || Self { timeout, ran: Arc::clone(&ran) })
  }
}

impl Actor for Noting {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(TICK * self.timeout));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ReceiveTimeout>() {
      self.ran.lock().push(self.timeout);
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
    } else if let Some(tick) = message.downcast_ref::<u32>() {
      self.ran.lock().push(*tick);
    }
    Ok(())
  }
}

/// Handles a message for as many ticks as the message says.
struct Working(TickClock);

impl Actor for Working {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ticks) = message.downcast_ref::<u32>() {
      self.0.advance(*ticks);
    }
    Ok(())
  }
}

fn note_after(scheduler: &dyn Scheduler, tick: u32, ran: &Ran) {
  let ran = Arc::clone(ran);
  let task = Arc::new(FnSchedulerTask::new(move || ran.lock().push(tick)));
  scheduler.schedule_once(TICK * tick, task, Arc::new(InlineTaskExecutor::new())).expect("schedule a task");
}

/// A system that its test drives. Its clock stands at tick zero.
struct World {
  system: ActorSystem,
  clock: TickClock,
  ran: Ran,
}

impl World {
  fn new(setup: ActorSystemSetup) -> Self {
    let system = ActorSystem::with_setup("DeadlineOrder", Arc::new(ChannelBoundary::new()), setup);
    let clock = TickClock::default();
    system.set_clock(Arc::new(clock.clone()));
    Self { system, clock, ran: Ran::default() }
  }

  fn start(&mut self, props: Props) -> ActorRef {
    let actor = self.system.actor_of(props);
    self.system.run_until_idle();
    actor
  }

  /// Starts an actor whose receive timeout is due at tick `timeout`.
  fn noting(&mut self, timeout: u32) -> ActorRef {
    self.start(Noting::props(timeout, &self.ran))
  }

  fn tell_after(&self, tick: u32, target: ActorRef) {
    let (message, sender) = (Message::new(tick), self.system.dead_letters());
    let executor = Arc::new(InlineTaskExecutor::new());
    let scheduler = self.system.scheduler();
    scheduler.schedule_once_message(TICK * tick, target, message, sender, executor).expect("schedule a message");
  }
}

/// A budget leaves the wheel behind the clock at the end of a turn.
#[test]
fn turns_with_a_budget_run_a_receive_timeout_and_a_task_in_the_order_they_were_due() {
  let budget = CatchUpTickBudget::new(2).expect("a positive budget");
  for (timeout, order) in [(7, [7, 10]), (13, [10, 13])] {
    let settings = SchedulerSettings::new(TICK).with_catch_up_tick_budget(budget);
    let mut world = World::new(ActorSystemSetup::empty().with_setup(settings));
    world.noting(timeout);
    note_after(world.system.scheduler().as_ref(), 10, &world.ran);
    world.clock.advance(20);
    for _ in 0..20 {
      world.system.run_one();
    }
    assert_eq!(*world.ran.lock(), order);
  }
}

/// A message to an actor of a calling-thread dispatcher runs the actor inside
/// the task that sends it, while the wheel still has later ticks to step through.
#[test]
fn an_actor_that_runs_inside_a_task_lets_no_receive_timeout_go_before_the_next_task() {
  let calling_thread = DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread };
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK));
  let mut world = World::new(setup.with_setup(Dispatchers::new(vec![calling_thread])));
  let noting = world.noting(8);
  let at_once = world.start(Noting::props(100, &world.ran).with_dispatcher(CALLING_THREAD));
  world.tell_after(3, at_once);
  note_after(world.system.scheduler().as_ref(), 4, &world.ran);
  world.tell_after(5, noting);
  world.clock.advance(10);
  world.system.run_until_idle();
  assert_eq!(*world.ran.lock(), [3, 4, 5, 8]);
}

/// Nobody may drive the system for long after this drive, so what comes due
/// while the mailboxes run does not wait for the next one.
#[test]
fn a_receive_timeout_and_a_task_that_come_due_in_a_drain_run_in_that_drain() {
  let mut world = World::new(ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK)));
  world.noting(8);
  let clock = world.clock.clone();
  let working = world.system.actor_of(Props::new(move || Working(clock.clone())));
  note_after(world.system.scheduler().as_ref(), 5, &world.ran);
  working.tell(10_u32, world.system.dead_letters());
  world.system.run_until_idle();
  assert_eq!(*world.ran.lock(), [5, 8]);
}

/// A task may drive the system itself. That drive ends although the rest of the
/// tick around it has not run, and no task is left out.
#[test]
fn a_drive_inside_a_task_ends_and_leaves_out_no_task() {
  let mut world = World::new(ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK)));
  let (system, scheduler) = (world.system.downgrade(), world.system.scheduler());
  let drive = Arc::new(FnSchedulerTask::new(move || system.run_until_idle()));
  scheduler.schedule_once(TICK * 5, drive, Arc::new(InlineTaskExecutor::new())).expect("schedule a task");
  for tick in [5, 6, 8] {
    note_after(scheduler.as_ref(), tick, &world.ran);
  }
  world.clock.advance(10);
  world.system.run_until_idle();
  world.ran.lock().sort_unstable();
  assert_eq!(*world.ran.lock(), [5, 6, 8]);
}

/// The actors run on a pool here and nobody drives the system, so its wheel
/// stands still. The threads of the pool look at the table all the same.
#[test]
fn a_receive_timeout_on_a_pool_waits_for_no_drive() {
  let (pool, clock, ran) = (HeldPool::default(), TickClock::default(), Ran::default());
  let boundary = Arc::new(ChannelBoundary::new());
  let executor = pooled_executor("TimeoutOnAPool", &boundary, &pool, Arc::new(StdLockFactory));
  executor.set_clock(Arc::new(clock.clone()));
  executor.try_spawn_user(Noting::props(8, &ran), None).expect("spawn an actor");
  let other = Props::new(|| Counter(Arc::new(AtomicUsize::new(0))));
  let other = executor.try_spawn_user(other, None).expect("spawn an actor");
  while pool.run_next() {}
  note_after(executor.revolver_scheduler().as_ref(), 5, &ran);
  clock.advance(10);
  assert!(executor.scheduler.needs_drive(), "the task waits for a drive");

  other.tell("message", other.no_sender());
  while pool.run_next() {}
  assert_eq!(*ran.lock(), [8]);
}

/// Two threads may look at the table at once. Wherever the other one comes in and
/// fires what is due at tick 5, the drive leaves alone what is due after the
/// moment it has come to.
#[test]
fn a_deadline_later_than_the_drive_has_come_does_not_fire() {
  let waiting = |actor: &ActorRef| actor.mailbox_endpoint().map_or(0, |mailbox| mailbox.number_of_messages());
  at_every_place(|place| {
    let (locks, clock) = (Arc::new(SectionLocks::default()), TickClock::default());
    let executor = executor_with("TwoLooks", &Arc::new(ChannelBoundary::new()), Dispatchers::with_defaults(), locks);
    executor.set_clock(Arc::new(clock.clone()));
    let [early, late] = [5, 8].map(|tick| {
      let actor = executor.try_spawn_user(Noting::props(tick, &Ran::default()), None).expect("spawn an actor");
      executor.schedule_fsm_state_timer(actor.key(), 1, TICK * tick, 1).expect("start a state timer");
      actor
    });
    executor.run_until_idle();
    clock.advance(10);

    let driven = Arc::clone(&executor);
    let drive = step_by_step(move || driven.fire_timers_due_by(&|_| Some(TICK * 7)));
    let is_inside = drive.run_around(place, || {
      let generation = executor.clock_sample().1;
      executor.fire_one_receive_timeout(TICK * 5, generation);
      executor.fire_one_fsm_timer(TICK * 10, TICK * 5, generation);
    });
    assert_eq!((waiting(&early), waiting(&late)), (2, 0), "the other thread came in at place {place}");
    is_inside
  });
}
