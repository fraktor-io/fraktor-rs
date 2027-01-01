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

//! Unit tests for when `graceful_stop` stops watching its target: when the
//! stop settles, and at the deadline on the asked system's scheduler when
//! nobody reads the result (#2475).

use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::Mutex;

use fraktor_actor_port::scheduler::SchedulerCloseError;
use fraktor_actor_port::{scheduler::TickOutcome, Clock};

use super::*;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::scheduler::{
  Cancellable, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup, SchedulerSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, PoisonPill, Props};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::Message;
use crate::kernel::pattern::AskError;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

mod graceful_stop_mbt_test;

const LONG: Duration = Duration::from_secs(60);
const PAST_LONG: Duration = Duration::from_secs(61);

#[derive(Default)]
struct ManualClock(AtomicU64);

impl ManualClock {
  fn advance(&self, by: Duration) {
    let nanos = u64::try_from(by.as_nanos()).expect("advance fits in u64 nanos");
    self.0.fetch_add(nanos, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

struct CountingScheduler {
  inner: Arc<LightArrayRevolverScheduler>,
  cancelled: Arc<AtomicUsize>,
}

struct CountingCancellable {
  inner: Arc<dyn Cancellable>,
  done: AtomicBool,
  cancelled: Arc<AtomicUsize>,
}

impl Cancellable for CountingCancellable {
  fn cancel(&self) -> bool {
    let was = self.inner.cancel();
    if was && !self.done.swap(true, Ordering::SeqCst) {
      self.cancelled.fetch_add(1, Ordering::SeqCst);
    }
    was
  }

  fn is_cancelled(&self) -> bool {
    self.inner.is_cancelled()
  }
}

impl Scheduler for CountingScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let inner = self.inner.schedule_once(delay, task, executor)?;
    Ok(Arc::new(CountingCancellable { inner, done: AtomicBool::new(false), cancelled: Arc::clone(&self.cancelled) }))
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.inner.schedule_with_fixed_delay(initial_delay, delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.inner.schedule_at_fixed_rate(initial_delay, interval, task, executor)
  }

  fn max_frequency(&self) -> f64 {
    self.inner.max_frequency()
  }

  fn is_ticking_here(&self) -> bool {
    self.inner.is_ticking_here()
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    self.inner.close()
  }
}

#[derive(Debug, PartialEq, Eq)]
enum Seen {
  Watch(ActorRef),
  Unwatch(ActorRef),
}

struct Rig {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  scheduler: Arc<LightArrayRevolverScheduler>,
  cancelled: Arc<AtomicUsize>,
  target: ActorRef,
  seen: Arc<Mutex<Vec<Seen>>>,
}

impl Rig {
  fn new() -> Self {
    let clock = Arc::new(ManualClock::default());
    let cancelled = Arc::new(AtomicUsize::new(0));
    let scheduler =
      Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::defaults(), clock.clone() as Arc<dyn Clock>));
    let counting = Arc::new(CountingScheduler { inner: Arc::clone(&scheduler), cancelled: Arc::clone(&cancelled) });
    let setup = ActorSystemSetup::empty()
      .with_setup(ClockSetup::new(clock.clone() as Arc<dyn Clock>))
      .with_setup(SchedulerSetup::new(move |_, _, _| counting.clone() as Arc<dyn Scheduler>));
    let mut system = ActorSystem::with_setup("GracefulStop", Arc::new(ChannelBoundary::new()), setup);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let dead_letters = system.dead_letters();
    let owner = dead_letters.dead_letters_owner().expect("the dead letters know their system").clone();
    let path = ActorPath::from_root(dead_letters.path().root().clone()).with_child("target");
    let target = next_actor_ref(path, Arc::new(FunctionBoundary::ignoring()))
      .with_system_route(Arc::new(move |message, _| match message {
        | SystemMessage::Watch { watcher, .. } => log.lock().unwrap().push(Seen::Watch(watcher)),
        | SystemMessage::Unwatch { watcher, .. } => log.lock().unwrap().push(Seen::Unwatch(watcher)),
        | _ => {},
      }))
      .with_owner_tables(owner);
    system.run_until_idle();
    Self { system, clock, scheduler, cancelled, target, seen }
  }

  fn watcher(&self) -> ActorRef {
    match self.seen.lock().unwrap().first() {
      | Some(Seen::Watch(watcher)) => watcher.clone(),
      | other => panic!("the stop watches the target first, saw {other:?}"),
    }
  }
}

#[test]
fn a_stop_that_times_out_unwatches_the_target_at_the_deadline_unread() {
  let rig = Rig::new();
  let _unread = graceful_stop_with(&rig.target, LONG, Message::new(PoisonPill));
  let watcher = rig.watcher();
  while rig.scheduler.next_tick() == TickOutcome::Advanced {}

  rig.clock.advance(PAST_LONG);
  while rig.scheduler.next_tick() == TickOutcome::Advanced {}

  assert_eq!(*rig.seen.lock().unwrap(), [Seen::Watch(watcher.clone()), Seen::Unwatch(watcher)]);
}

#[test]
fn a_stop_whose_target_terminated_keeps_the_watch_and_cancels_its_deadline() {
  let rig = Rig::new();
  let stop = graceful_stop_with(&rig.target, LONG, Message::new(PoisonPill));
  let watcher = rig.watcher();
  let before = rig.cancelled.load(Ordering::SeqCst);

  drop(watcher.send_system_message(SystemMessage::DeathWatchNotification {
    actor: rig.target.clone(),
    existence_confirmed: true,
    address_terminated: false,
  }));

  assert_eq!(*rig.seen.lock().unwrap(), [Seen::Watch(watcher)]);
  assert_eq!(rig.cancelled.load(Ordering::SeqCst), before + 1, "the settled stop cancels its deadline");
  assert!(matches!(stop.try_await_result(Duration::ZERO), Ok(true)));
}

#[test]
fn a_stop_answered_by_another_message_unwatches_the_target_at_once() {
  let mut rig = Rig::new();
  let stop = graceful_stop_with(&rig.target, LONG, Message::new(PoisonPill));
  let watcher = rig.watcher();
  let before = rig.cancelled.load(Ordering::SeqCst);
  let sender = rig.system.function_ref("other", |_: Option<&ActorRef>, _: Message| {});

  watcher.tell("not a Terminated", sender);

  assert_eq!(*rig.seen.lock().unwrap(), [Seen::Watch(watcher.clone()), Seen::Unwatch(watcher)]);
  assert_eq!(rig.cancelled.load(Ordering::SeqCst), before + 1, "the settled stop cancels its deadline");
  assert!(matches!(stop.try_await_result(Duration::ZERO), Ok(false)));
}

#[test]
fn zero_timeout_graceful_stop_times_out_even_if_target_already_stopped() {
  struct Idle;
  impl Actor for Idle {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  let clock = Arc::new(ManualClock::default());
  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone() as Arc<dyn Clock>));
  let mut system = ActorSystem::with_setup("GracefulStopZero", Arc::new(ChannelBoundary::new()), setup);
  let target = system.actor_of(Props::new(|| Idle));
  system.run_until_idle();
  target.tell(PoisonPill, target.no_sender());
  system.run_until_idle();

  let stop = graceful_stop_with(&target, Duration::ZERO, Message::new(PoisonPill));
  // With a zero timeout, the scheduler task runs on the first tick before
  // any watch notification settles the stop, or completes as timed out.
  clock.advance(Duration::from_millis(200));
  system.run_until_idle();

  assert!(matches!(stop.try_await_result(Duration::ZERO), Err(AskError::AskTimedOut(_))));
}

// `gracefulStop` sends the stop message with `target.tell(stopMessage,
// Actor.noSender)` (`GracefulStopSupport.scala:64`), and the target reads
// `deadLetters` as its sender (`ActorCell.scala:615-619`, `Envelope.apply`).
#[test]
fn the_stop_message_reaches_the_target_from_dead_letters() {
  struct StopsOnRecord(Arc<Mutex<Vec<ActorRef>>>);

  impl Actor for StopsOnRecord {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      self.0.lock().unwrap().push(context.sender());
      let me = context.self_ref();
      context.stop(&me);
      Ok(())
    }
  }

  let mut system = ActorSystem::new("GracefulStopSender", Arc::new(ChannelBoundary::new()));
  let senders = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&senders);
  let target = system.actor_of(Props::new(move || StopsOnRecord(Arc::clone(&recorded))));
  system.run_until_idle();

  let stopped = graceful_stop_with(&target, Duration::from_secs(5), Message::new("stop"));
  system.run_until_idle();

  assert!(stopped.is_completed());
  assert_eq!(*senders.lock().unwrap(), alloc::vec![system.dead_letters()]);
}

// `gracefulStop` sends the stop message from `Actor.noSender`, and
// `FunctionRef.!` hands that `null` to its function as it is
// (`ActorRef.scala:868-873`).
#[test]
fn the_stop_message_reaches_a_function_reference_from_no_sender() {
  let mut system = ActorSystem::new("GracefulStopFunctionSender", Arc::new(ChannelBoundary::new()));
  let senders = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&senders);
  let target = system.function_ref("target", move |sender: Option<&ActorRef>, _: Message| {
    recorded.lock().unwrap().push(sender.cloned());
  });
  let _stop = graceful_stop_with(&target, Duration::from_secs(5), Message::new("stop"));
  system.run_until_idle();

  assert_eq!(*senders.lock().unwrap(), alloc::vec![None]);
}
