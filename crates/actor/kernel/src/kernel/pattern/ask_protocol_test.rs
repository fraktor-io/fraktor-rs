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

//! Unit tests for the ask protocol's reply slot: what it releases, which
//! lock a piped recipient may take, what a scheduler-reserved deadline ends,
//! and the wakers a wait leaves (#2475).

mod ask_awaiter_lock_test;
mod ask_start_deadline_test;

use alloc::{boxed::Box, format};
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use core::task::{Poll, Waker};
use core::time::Duration;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::vec::Vec;

use fraktor_actor_port::scheduler::SchedulerCloseError;
use fraktor_actor_port::{
  scheduler::TickOutcome, Clock, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, WakeSignal,
  WakeSignalFactory,
};

use super::{AskDeadline, AskFailure};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
use crate::kernel::actor::scheduler::{
  Cancellable, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup, SchedulerSetup};
use crate::kernel::actor::Status;
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, SystemMessage, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::pattern::UnsupportedRecipientError;
use crate::kernel::routing::AskTimeoutError;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::timing::timeout::Timeout;

pub(super) const TIMEOUT: Duration = Duration::from_secs(1);
pub(super) const PAST_TIMEOUT: Duration = Duration::from_millis(1200);

#[derive(Default)]
pub(super) struct ManualClock(AtomicU64);

impl ManualClock {
  pub(super) fn advance(&self, by: Duration) {
    let nanos = u64::try_from(by.as_nanos()).expect("advance fits in u64 nanos");
    self.0.fetch_add(nanos, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

struct TrackedScheduler {
  inner: Arc<LightArrayRevolverScheduler>,
  armed: Arc<AtomicUsize>,
}

struct TrackedTask {
  inner: Arc<dyn SchedulerTask>,
  done: Arc<AtomicBool>,
  armed: Arc<AtomicUsize>,
}

impl TrackedTask {
  fn finish(&self) {
    if !self.done.swap(true, Ordering::SeqCst) {
      self.armed.fetch_sub(1, Ordering::SeqCst);
    }
  }
}

impl SchedulerTask for TrackedTask {
  fn run(&self) {
    self.finish();
    self.inner.run();
  }
}

impl Drop for TrackedTask {
  fn drop(&mut self) {
    self.finish();
  }
}

struct TrackedCancellable {
  inner: Arc<dyn Cancellable>,
  done: Arc<AtomicBool>,
  armed: Arc<AtomicUsize>,
}

impl Cancellable for TrackedCancellable {
  fn cancel(&self) -> bool {
    let cancelled = self.inner.cancel();
    if cancelled && !self.done.swap(true, Ordering::SeqCst) {
      self.armed.fetch_sub(1, Ordering::SeqCst);
    }
    cancelled
  }

  fn is_cancelled(&self) -> bool {
    self.inner.is_cancelled()
  }
}

impl Scheduler for TrackedScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let done = Arc::new(AtomicBool::new(false));
    let tracked_task: Arc<dyn SchedulerTask> =
      Arc::new(TrackedTask { inner: task, done: Arc::clone(&done), armed: Arc::clone(&self.armed) });
    self.armed.fetch_add(1, Ordering::SeqCst);
    match self.inner.schedule_once(delay, tracked_task, executor) {
      | Ok(cancellable) => {
        Ok(Arc::new(TrackedCancellable { inner: cancellable, done, armed: Arc::clone(&self.armed) }))
      },
      | Err(error) => {
        if !done.swap(true, Ordering::SeqCst) {
          self.armed.fetch_sub(1, Ordering::SeqCst);
        }
        Err(error)
      },
    }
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

pub(super) struct ManualSystem {
  pub(super) system: ActorSystem,
  pub(super) clock: Arc<ManualClock>,
  pub(super) scheduler: Arc<LightArrayRevolverScheduler>,
  armed: Arc<AtomicUsize>,
}

impl ManualSystem {
  pub(super) fn new(name: &str) -> Self {
    let clock = Arc::new(ManualClock::default());
    let armed = Arc::new(AtomicUsize::new(0));
    let scheduler =
      Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::defaults(), clock.clone() as Arc<dyn Clock>));
    let tracked = Arc::new(TrackedScheduler { inner: Arc::clone(&scheduler), armed: Arc::clone(&armed) });
    let setup = ActorSystemSetup::empty()
      .with_setup(ClockSetup::new(clock.clone() as Arc<dyn Clock>))
      .with_setup(SchedulerSetup::new(move |_, _, _| tracked.clone() as Arc<dyn Scheduler>));
    let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    Self { system, clock, scheduler, armed }
  }

  pub(super) fn armed(&self) -> usize {
    self.armed.load(Ordering::SeqCst)
  }

  pub(super) fn drive(&self) {
    while self.scheduler.next_tick() == TickOutcome::Advanced {}
  }
}

/// Shares the sender an ask used, so a test can reply to it.
#[derive(Clone, Default)]
pub(super) struct AskSender {
  sender: Arc<Mutex<Option<ActorRef>>>,
}

impl AskSender {
  pub(super) fn set(&self, sender: Option<&ActorRef>) {
    *self.sender.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = sender.cloned();
  }

  pub(super) fn take(&self) -> ActorRef {
    self
      .sender
      .lock()
      .unwrap_or_else(|poisoned| poisoned.into_inner())
      .take()
      .expect("the responder captured the sender")
  }
}

pub(super) type Received = Arc<Mutex<Vec<(Message, bool)>>>;

pub(super) fn recorder(system: &mut ActorSystem, slot: &Arc<super::AskSlot>) -> (ActorRef, Received) {
  let slot = Arc::downgrade(slot);
  let received = Arc::new(Mutex::new(Vec::new()));
  let recorded = received.clone();
  let recipient = system.function_ref("recipient", move |_sender: Option<&ActorRef>, message: Message| {
    let free = slot.upgrade().is_none_or(|slot| slot.try_with(|_| ()).is_some());
    recorded.lock().unwrap().push((message, free));
  });
  (recipient, received)
}

pub(super) fn is_timed_out_failure(message: &Message) -> bool {
  message
    .downcast_ref::<Status>()
    .and_then(Status::cause)
    .is_some_and(|cause| cause.downcast_ref::<AskTimeoutError>().is_some())
}

#[test]
fn dropping_unanswered_watched_ask_releases_the_reply_slot() {
  let mut rig = ManualSystem::new("AskProtocolSpec");
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    rig.system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));
  let watcher = rig.system.function_ref("watcher", |_: Option<&ActorRef>, _: Message| {});

  let future =
    responder.start_ask_with("responder", AskDeadline::Unspecified, |replier| responder.tell("question", replier));
  let weak_slot = Arc::downgrade(&future.slot);
  let replier = ask_sender.take();
  drop(replier.send_system_message(SystemMessage::Watch { watchee: replier.clone(), watcher }));

  drop(future);
  drop(replier);
  assert!(weak_slot.upgrade().is_none(), "the watched ask kept its reply slot alive");
}

#[test]
fn ask_timeout_sends_the_piped_failure_outside_the_reply_slot_lock() {
  let mut rig = ManualSystem::new("AskTimeoutLock");
  let responder = rig.system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let deadline = AskDeadline::from_timeout(Timeout::new(TIMEOUT), &responder, "&str", None);
  let future = responder.start_ask_with("responder", deadline, |replier| responder.tell("question", replier));
  rig.drive();
  let (recipient, received) = recorder(&mut rig.system, &future.slot);
  future.pipe_to(recipient);

  rig.clock.advance(PAST_TIMEOUT);
  assert!(!future.is_completed(), "looking past the deadline does not expire the ask");
  rig.drive();
  rig.system.run_until_idle();

  assert!(future.is_completed(), "the scheduler expires the ask at its deadline");
  let received = received.lock().unwrap();
  assert_eq!(received.len(), 1, "the expiry is piped once");
  assert!(is_timed_out_failure(&received[0].0), "the expiry is piped as Status::failure");
  assert!(received[0].1, "the piped recipient must be able to reenter the ask");
}

#[test]
fn the_deadline_fails_a_piped_recipient_with_nobody_looking() {
  let mut rig = ManualSystem::new("AskUnreadPipe");
  let responder = rig.system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let deadline = AskDeadline::from_timeout(Timeout::new(TIMEOUT), &responder, "&str", None);
  let future = responder.start_ask_with("responder", deadline, |replier| responder.tell("question", replier));
  rig.drive();
  let (recipient, received) = recorder(&mut rig.system, &future.slot);
  future.pipe_to(recipient);
  drop(future);

  rig.clock.advance(PAST_TIMEOUT);
  rig.drive();
  rig.system.run_until_idle();

  let received = received.lock().unwrap();
  assert_eq!(received.len(), 1, "the expiry is piped once even when the future was dropped");
  assert!(is_timed_out_failure(&received[0].0));
}

#[test]
fn an_ask_past_its_deadline_at_its_systems_termination_stays_pending() {
  let mut rig = ManualSystem::new("AskTerminatePastDeadline");
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    rig.system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));
  let deadline = AskDeadline::from_timeout(Timeout::new(TIMEOUT), &responder, "&str", None);
  let future = responder.start_ask_with("responder", deadline, |replier| responder.tell("question", replier));
  rig.drive();

  rig.clock.advance(PAST_TIMEOUT);
  drop(rig.system.terminate());

  assert!(!future.is_completed(), "closing the scheduler discards pending timeout tasks without expiring the ask");
  let replier = ask_sender.take();
  replier.tell("late reply", responder);
  assert!(
    matches!(future.poll_result(Waker::noop()), Poll::Ready(Ok(reply)) if reply.downcast_ref::<&str>() == Some(&"late reply"))
  );
}

#[test]
fn death_watch_notification_to_ended_reply_address_goes_to_dead_letters_with_dead_letters_sender() {
  let mut rig = ManualSystem::new("AskTerminatedDeadLetterSender");
  let dead = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&dead);
  let listener = rig.system.function_ref("letters", move |_: Option<&ActorRef>, message: Message| {
    if let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() {
      recorded.lock().unwrap().push(letter.clone());
    }
  });
  assert!(rig.system.event_stream().subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>()));

  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    rig.system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));
  let deadline = AskDeadline::from_timeout(Timeout::new(TIMEOUT), &responder, "&str", None);
  let _future = responder.start_ask_with("responder", deadline, |replier| responder.tell("question", replier));
  let replier = ask_sender.take();
  replier.tell("done", responder.clone());
  rig.system.run_until_idle();

  drop(replier.send_system_message(SystemMessage::DeathWatchNotification {
    actor: responder,
    existence_confirmed: true,
    address_terminated: false,
  }));
  rig.system.run_until_idle();

  let letters = dead.lock().unwrap();
  assert_eq!(letters.len(), 1);
  assert_eq!(letters[0].sender(), &rig.system.dead_letters(), "AskSupport.scala:617,634 sends with Actor.noSender");
}

struct NoOpSignal;
impl WakeSignal for NoOpSignal {
  fn wait(&self, _max: Duration) -> bool {
    false
  }
  fn notify(&self) {}
}

struct NoOpSignalFactory;
impl WakeSignalFactory for NoOpSignalFactory {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(NoOpSignal)
  }
}

#[derive(Clone, Default)]
struct QueuedDispatcher {
  tasks: Arc<Mutex<VecDeque<Runnable>>>,
  holding: Arc<AtomicBool>,
}

impl QueuedDispatcher {
  fn hold(&self) {
    self.holding.store(true, Ordering::SeqCst);
  }

  /// Runs what waits, and each later task on the thread that brings it.
  fn release(&self) -> usize {
    self.holding.store(false, Ordering::SeqCst);
    self.drain()
  }

  fn drain(&self) -> usize {
    let mut ran = 0;
    loop {
      let next = self.tasks.lock().unwrap().pop_front();
      let Some(task) = next else {
        return ran;
      };
      task.run();
      ran += 1;
    }
  }
}

struct QueuedExecutor {
  tasks: Arc<Mutex<VecDeque<Runnable>>>,
  holding: Arc<AtomicBool>,
}

impl DispatcherExecutor for QueuedExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.holding.load(Ordering::SeqCst) {
      self.tasks.lock().unwrap().push_back(task);
    } else {
      task.run();
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for QueuedDispatcher {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(QueuedExecutor { tasks: Arc::clone(&self.tasks), holding: Arc::clone(&self.holding) })
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(QueuedExecutor { tasks: Arc::clone(&self.tasks), holding: Arc::clone(&self.holding) })
  }
}

fn system_with_dispatcher(dispatcher: QueuedDispatcher) -> ActorSystem {
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(dispatcher), Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(NoOpSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup("AskQueuedObserver", Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn timeout_dispatches_pipe_to_on_dispatcher_instead_of_scheduler_thread() {
  let mut rig = ManualSystem::new("AskTimeoutDispatch");
  let responder = rig.system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let deadline = AskDeadline::from_timeout(Timeout::new(TIMEOUT), &responder, "&str", None);
  let future = responder.start_ask_with("responder", deadline, |replier| responder.tell("question", replier));
  rig.drive();

  let dispatcher = QueuedDispatcher::default();
  let mut observer = system_with_dispatcher(dispatcher.clone());
  let seen = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&seen);
  let target = observer.function_ref("target", move |_: Option<&ActorRef>, message: Message| {
    recorded.lock().unwrap().push(message);
  });
  dispatcher.hold();
  future.pipe_to(target);

  rig.clock.advance(PAST_TIMEOUT);
  rig.drive();

  assert!(seen.lock().unwrap().is_empty(), "pipe_to delivery is queued on the target dispatcher");
  assert!(dispatcher.drain() >= 1);
  observer.run_until_idle();
  assert_eq!(seen.lock().unwrap().len(), 1);
  assert!(is_timed_out_failure(&seen.lock().unwrap()[0]));
  // The end of the system waits for its default dispatcher
  // (`ActorSystem.scala:1137-1141`).
  dispatcher.release();
  assert!(observer.terminate_and_run().is_completed());
}

#[test]
fn refused_expiry_does_not_clear_watchers_or_wedge_later_reply() {
  use crate::kernel::pattern::temporary_reply::{ReplyOutcome, TemporaryReply};

  let mut rig = ManualSystem::new("AskRefusedExpiry");
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    rig.system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| captured.set(sender));
  let notices = Arc::new(Mutex::new(0_usize));
  let noticed = Arc::clone(&notices);
  let watcher = rig.system.function_ref("watcher", move |_: Option<&ActorRef>, _: Message| {
    *noticed.lock().unwrap() += 1;
  });

  let deadline = AskDeadline::from_timeout(Timeout::new(TIMEOUT), &responder, "&str", None);
  let slot = Arc::new(super::new_slot(super::AskState::new(deadline)));
  let sink = super::AskSink { slot: Arc::clone(&slot), asked_system: None };
  let reply = TemporaryReply::new(sink);
  let address = rig.system.function_ref("temp-addr", |_: Option<&ActorRef>, _: Message| {});
  TemporaryReply::route_system_message(
    Some(&reply),
    SystemMessage::Watch { watchee: address.clone(), watcher },
    address,
  );

  // Mark system terminated in the ask lifecycle so expiry is refused.
  slot.with(|state| {
    assert!(state.lifecycle.terminate_system());
  });
  let cause = AskTimeoutError::timed_out(&responder, TIMEOUT, "&str", None);
  assert!(reply.try_finish(ReplyOutcome::TimedOut(cause)).is_err(), "expiry after system termination must be refused");

  // A subsequent reply must still succeed and notify the retained watcher.
  assert!(reply.try_finish(ReplyOutcome::Reply(Message::new("late-ok"))).is_ok());
  assert_eq!(*notices.lock().unwrap(), 1, "retained watcher must still be notified by the later reply");
  assert!(ask_sender.sender.lock().unwrap().is_none());
}

// `AskableActorRef.internalAsk` fails with `unsupportedRecipientType` for a
// recipient without a provider, and does not send (`AskSupport.scala:382`).
#[test]
fn a_timed_ask_to_a_recipient_without_a_system_fails_with_a_typed_error() {
  let recipient = ActorRef::ignore();
  let deadline = AskDeadline::from_timeout(Timeout::new(TIMEOUT), &recipient, "&str", None);

  let (future, sent) = recipient.start_ask_returning("nobody", deadline, |_| ());

  assert!(sent.is_none(), "the question is not sent");
  let Poll::Ready(Err(AskFailure::Failed(cause))) = future.poll_result(Waker::noop()) else {
    panic!("the ask fails at once");
  };
  let cause = cause.downcast_ref::<UnsupportedRecipientError>().expect("the cause is typed");
  assert_eq!(cause.recipient(), format!("{recipient}"));
}
