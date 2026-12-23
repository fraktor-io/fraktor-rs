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
//! lock a piped recipient may take, the deadline a pipe arms, and the wakers a
//! wait leaves.

mod ask_awaiter_lock_test;
mod ask_start_deadline_test;

use crate::kernel::tests::dilated;
use core::task::Poll;
use core::time::Duration;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::vec::Vec;

use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, WakeSignal, WakeSignalFactory,
};

use super::{AskDeadline, AskFailure, AskTimer, TimerCancel, TimerDecision};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::Status;
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, SystemMessage, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  advance_manual_clock, armed_decisions, manual_deadline, run_due_decisions, ChannelBoundary, MANUAL_ASK_TIMER,
};

/// A timer for tests whose asks schedule no watcher deadline.
use crate::kernel::routing::AskTimeoutException;
use std::boxed::Box;
use std::panic;
use std::string::String;
use std::sync;
use std::task;
use std::thread_local;
const NO_DEADLINES: AskTimer = AskTimer { schedule_after: no_deadline, now: AskTimer::LINKED.now };

fn no_deadline(_delay: Duration, _decide: TimerDecision) -> TimerCancel {
  panic!("these tests schedule no watcher deadline")
}

fn system() -> ActorSystem {
  ActorSystem::new("AskProtocolSpec", Arc::new(ChannelBoundary::new()))
}

/// Shares the sender an ask used, so a test can reply to it.
#[derive(Clone, Default)]
struct AskSender {
  sender: Arc<Mutex<Option<ActorRef>>>,
}

impl AskSender {
  fn set(&self, sender: Option<&ActorRef>) {
    *self.sender.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = sender.cloned();
  }

  fn take(&self) -> ActorRef {
    self
      .sender
      .lock()
      .unwrap_or_else(|poisoned| poisoned.into_inner())
      .take()
      .expect("the responder captured the sender")
  }
}

fn ask(responder: &ActorRef, deadline: AskDeadline) -> super::AskHandle {
  responder.start_ask_with("responder", deadline, NO_DEADLINES, |replier| responder.tell("question", replier))
}

#[test]
fn dropping_unanswered_watched_ask_releases_the_reply_slot() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));
  let watcher = system.function_ref("watcher", |_: Option<&ActorRef>, _: Message| {});

  let future = ask(&responder, AskDeadline::Unspecified);
  let weak_slot = Arc::downgrade(&future.slot);
  let replier = ask_sender.take();
  drop(replier.send_system_message(SystemMessage::Watch { watchee: replier.clone(), watcher }));

  drop(future);
  drop(replier);
  assert!(weak_slot.upgrade().is_none(), "the watched ask kept its reply slot alive");
}

/// The timeout of the asks on the manual clock.
const TIMEOUT: Duration = Duration::from_secs(1);

/// An ask to `responder` whose deadline and timer are the manual ones, so the
/// test decides when the deadline passes.
fn ask_held(responder: &ActorRef) -> super::AskHandle {
  let deadline = manual_deadline(TIMEOUT, responder, "&str");
  responder.start_ask_with("responder", deadline, MANUAL_ASK_TIMER, |replier| responder.tell("question", replier))
}

/// The messages a [`recorder`] got, each with whether the reply slot was free
/// when it arrived.
type Received = Arc<Mutex<Vec<(Message, bool)>>>;

/// A recipient that records each message, and whether the reply slot `slot`
/// was free when it arrived.
fn recorder(system: &mut ActorSystem, slot: &Arc<super::AskSlot>) -> (ActorRef, Received) {
  let slot = Arc::downgrade(slot);
  let received = Arc::new(Mutex::new(Vec::new()));
  let recorded = received.clone();
  let recipient = system.function_ref("recipient", move |_sender: Option<&ActorRef>, message: Message| {
    let free = slot.upgrade().is_none_or(|slot| slot.try_with(|_| ()).is_some());
    recorded.lock().unwrap().push((message, free));
  });
  (recipient, received)
}

fn is_timed_out_failure(message: &Message) -> bool {
  message
    .downcast_ref::<Status>()
    .and_then(Status::cause)
    .is_some_and(|cause| cause.downcast_ref::<AskTimeoutException>().is_some())
}

#[test]
fn ask_timeout_sends_the_piped_failure_outside_the_reply_slot_lock() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask_held(&responder);
  let (recipient, received) = recorder(&mut system, &future.slot);
  future.pipe_to(recipient);
  advance_manual_clock(TIMEOUT);

  assert!(future.is_completed(), "looking at the ask after its deadline expires it");
  let received = received.lock().unwrap();
  assert_eq!(received.len(), 1, "the expiry is piped once");
  assert!(is_timed_out_failure(&received[0].0), "the expiry is piped as Status::failure");
  assert!(received[0].1, "the piped recipient must be able to reenter the ask");
}

#[test]
fn a_pipe_arms_the_deadline_that_fails_its_recipient() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask_held(&responder);
  let (recipient, received) = recorder(&mut system, &future.slot);
  future.pipe_to(recipient);
  assert_eq!(armed_decisions(), 1, "the pipe arms the ask's deadline");

  advance_manual_clock(TIMEOUT);
  run_due_decisions();

  let received = received.lock().unwrap();
  assert_eq!(received.len(), 1, "the deadline pipes the expiry once");
  assert!(is_timed_out_failure(&received[0].0), "the expiry is piped as Status::failure");
  assert!(received[0].1, "the deadline sends outside the reply slot lock");
}

#[test]
fn the_deadline_of_a_dropped_piped_ask_holds_its_slot_until_it_runs() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask_held(&responder);
  let weak_slot = Arc::downgrade(&future.slot);
  let (recipient, received) = recorder(&mut system, &future.slot);
  future.pipe_to(recipient);
  drop(future);
  assert!(weak_slot.upgrade().is_some(), "the armed deadline keeps the slot of the dropped ask");

  advance_manual_clock(TIMEOUT);
  run_due_decisions();

  assert_eq!(received.lock().unwrap().len(), 1, "the dropped ask still fails its piped recipient");
  assert!(weak_slot.upgrade().is_none(), "the deadline released the slot once it ran");
}

#[test]
fn a_reply_stops_the_deadline_and_releases_the_slot() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));
  let future = ask_held(&responder);
  let weak_slot = Arc::downgrade(&future.slot);
  let (recipient, received) = recorder(&mut system, &future.slot);
  future.pipe_to(recipient);
  let replier = ask_sender.take();
  replier.tell("reply", responder);
  assert_eq!(armed_decisions(), 0, "the reply stopped the deadline");

  drop(future);
  drop(replier);
  assert!(
    weak_slot.upgrade().is_none(),
    "nothing holds the slot of the replied ask, though the timer keeps the stopped decision"
  );
  let received = received.lock().unwrap();
  assert_eq!(received.len(), 1, "only the reply is piped");
  assert_eq!(received[0].0.downcast_ref::<&str>(), Some(&"reply"));
}

#[test]
fn waits_that_end_leave_no_wakers_behind() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask(&responder, AskDeadline::Unspecified);

  for _ in 0..100 {
    assert!(matches!(future.try_await_result(Duration::ZERO), Err(AskFailure::WaitTimedOut)));
  }
  assert!(matches!(future.try_await_result(dilated(Duration::from_millis(5))), Err(AskFailure::WaitTimedOut)));

  assert!(future.slot.with(|state| state.wakers.is_empty()), "every wait removed its waker when it ended");
}

#[test]
fn a_panicking_piped_recipient_does_not_stop_the_next_expiry_or_the_wait() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask_held(&responder);
  let panicking =
    system.function_ref("panicking", |_: Option<&ActorRef>, _: Message| panic!("piped recipient failure"));
  let (recipient, received) = recorder(&mut system, &future.slot);
  future.pipe_to(panicking);
  future.pipe_to(recipient);
  assert_eq!(armed_decisions(), 1, "both recipients are piped before the deadline");
  advance_manual_clock(TIMEOUT);

  let result = panic::catch_unwind(panic::AssertUnwindSafe(|| future.is_completed()));

  assert!(matches!(result, Ok(true)), "looking at the ask gets its expiry, not the panic");
  assert_eq!(received.lock().unwrap().len(), 1, "the panic did not stop the next recipient's expiry");
}

/// Ends the ask held by `future` with `outcome` straight through its reply
/// address, simulating a reply or stop racing with the deadline timer.
fn end_after_the_deadline(future: &super::AskHandle, outcome: super::ReplyOutcome) {
  let reply = future.reply.clone().expect("the ask has a reply address");
  assert!(reply.finish(outcome), "the ask was pending");
}

#[test]
fn a_reply_recorded_after_the_deadline_before_timer_keeps_the_reply() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask_held(&responder);
  advance_manual_clock(TIMEOUT);

  end_after_the_deadline(&future, super::ReplyOutcome::Reply(Message::new("late")));

  assert!(
    future.slot.with(|state| matches!(state.outcome, Some(super::AskOutcome::Reply { .. }))),
    "a reply arriving before the timeout timer runs wins"
  );
}

#[test]
fn a_stop_recorded_after_the_deadline_before_timer_completes_as_failed() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask_held(&responder);
  advance_manual_clock(TIMEOUT);

  end_after_the_deadline(&future, super::ReplyOutcome::Stopped);

  assert!(
    future.slot.with(|state| matches!(state.outcome, Some(super::AskOutcome::Failed { .. }))),
    "a stop arriving before the timeout timer runs completes with ActorKilledException"
  );
}

#[test]
fn a_reply_recorded_before_the_deadline_keeps_the_reply() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask_held(&responder);
  advance_manual_clock(TIMEOUT - Duration::from_nanos(1));

  end_after_the_deadline(&future, super::ReplyOutcome::Reply(Message::new("in time")));

  assert!(
    future.slot.with(|state| matches!(state.outcome, Some(super::AskOutcome::Reply { .. }))),
    "the reply came in time"
  );
}

// #1452: the deadline of an ask rides on the scheduler of the asked actor's
// system, whose close drops it (`LightArrayRevolverScheduler.scala` L188-210,
// `AskSupport.scala` L379, L725-741). An ask that is pending when that system
// terminates never expires; one past its deadline expires as at its time.

#[test]
fn an_ask_pending_at_its_systems_termination_keeps_no_deadline() {
  let mut system = system();
  let mut observer = ActorSystem::new("AskProtocolObserver", Arc::new(ChannelBoundary::new()));
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask_held(&responder);
  let (recipient, received) = recorder(&mut observer, &future.slot);
  future.pipe_to(recipient);
  assert_eq!(armed_decisions(), 1, "the pipe arms the ask's deadline");

  drop(system.terminate_and_run());
  assert_eq!(armed_decisions(), 0, "the termination stops the ask's deadline");

  advance_manual_clock(TIMEOUT * 2);
  run_due_decisions();
  assert!(!future.is_completed(), "the ask stays pending past its deadline");
  observer.run_until_idle();
  assert!(received.lock().unwrap().is_empty(), "the piped recipient gets nothing");

  let reply = Arc::downgrade(future.reply.as_ref().expect("the ask has a reply address"));
  drop(future);
  assert!(reply.upgrade().is_none(), "the stopped deadline no longer holds the ask");
  drop(observer.terminate());
}

#[test]
fn an_ask_past_its_deadline_at_its_systems_termination_expires() {
  let mut system = system();
  let mut observer = ActorSystem::new("AskProtocolObserver", Arc::new(ChannelBoundary::new()));
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask_held(&responder);
  let (recipient, received) = recorder(&mut observer, &future.slot);
  future.pipe_to(recipient);
  advance_manual_clock(TIMEOUT);

  drop(system.terminate_and_run());
  observer.run_until_idle();

  let received = received.lock().unwrap();
  assert_eq!(received.len(), 1, "the expiry is piped once");
  assert!(is_timed_out_failure(&received[0].0), "the expiry is piped as Status::failure");
  drop(observer.terminate());
}

thread_local! {
  /// The decisions the keeping timer was handed, on this thread.
  static KEPT: core::cell::RefCell<Vec<TimerDecision>> = const { core::cell::RefCell::new(Vec::new()) };
}

/// A timer whose clock never reaches a deadline and that keeps each decision
/// for the test to run, so a decision runs while the ask is still before its
/// deadline.
const KEEPING: AskTimer = AskTimer { schedule_after: keep, now: before_any_deadline };

fn keep(_delay: Duration, decide: TimerDecision) -> TimerCancel {
  KEPT.with(|kept| kept.borrow_mut().push(decide));
  Box::new(|| {})
}

fn before_any_deadline() -> Duration {
  Duration::ZERO
}

#[test]
fn a_decision_that_runs_after_the_termination_does_not_arm_the_discarded_deadline_again() {
  let mut system = system();
  let mut observer = ActorSystem::new("AskProtocolObserver", Arc::new(ChannelBoundary::new()));
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let cause = AskTimeoutException::new(String::from("timed out"));
  let future = responder.start_ask_with("responder", AskDeadline::At(TIMEOUT, cause), KEEPING, |replier| {
    responder.tell("question", replier);
  });
  let (recipient, _received) = recorder(&mut observer, &future.slot);
  future.pipe_to(recipient);
  let decision = KEPT.with(|kept| kept.borrow_mut().pop()).expect("the pipe arms the deadline");

  // The termination discards the deadline while the decision, about to run,
  // still holds the ask: the state the race between them leaves.
  future.slot.with(|state| state.deadline = AskDeadline::Discarded);
  assert!(decision().is_none(), "the discarded deadline does not expire");

  assert!(KEPT.with(|kept| kept.borrow().is_empty()), "the decision does not arm the discarded deadline again");
  drop(observer.terminate());
}

#[test]
fn a_wait_on_an_ask_without_its_deadline_tells_a_reply_after_its_limit_apart() {
  let mut state = super::AskState::new(AskDeadline::Discarded, NO_DEADLINES);
  drop(state.complete(Message::new("late"), Duration::from_secs(3)));

  assert!(
    matches!(state.result_for_wait(Duration::from_secs(2)), Some(Err(AskFailure::WaitTimedOut))),
    "a wait whose limit came before the reply fails"
  );
  assert!(matches!(state.result_for_wait(Duration::from_secs(4)), Some(Ok(_))), "a later wait reads the reply");
}

/// A waker that moves the manual clock on by `by` when woken, as an expiry
/// that takes time would.
struct AdvancesClock(Duration);

impl task::Wake for AdvancesClock {
  fn wake(self: sync::Arc<Self>) {
    advance_manual_clock(self.0);
  }
}

#[test]
fn the_time_an_expiry_takes_at_the_termination_does_not_expire_a_later_pending_ask() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let first = ask_held(&responder);
  let later = {
    let deadline = manual_deadline(TIMEOUT * 2, &responder, "&str");
    responder.start_ask_with("responder", deadline, MANUAL_ASK_TIMER, |replier| responder.tell("question", replier))
  };
  let waker = task::Waker::from(sync::Arc::new(AdvancesClock(TIMEOUT * 2)));
  first.slot.with(|state| state.register(&waker));
  advance_manual_clock(TIMEOUT);

  drop(system.terminate_and_run());

  assert!(first.is_completed(), "the ask past its deadline at the termination expires");
  assert!(!later.is_completed(), "the ask pending at the termination stays pending");
  advance_manual_clock(TIMEOUT * 2);
  run_due_decisions();
  assert!(!later.is_completed(), "its deadline was discarded");
}

type QueuedTask = Box<dyn FnOnce() + Send>;
type TaskQueue = Arc<Mutex<VecDeque<QueuedTask>>>;

#[derive(Clone, Default)]
struct QueuedDispatcher {
  tasks: TaskQueue,
  holding: Arc<AtomicBool>,
}

impl QueuedDispatcher {
  fn hold(&self) {
    self.holding.store(true, Ordering::SeqCst);
  }

  fn drain(&self) -> usize {
    let mut ran = 0;
    loop {
      let next = self.tasks.lock().unwrap_or_else(|p| p.into_inner()).pop_front();
      let Some(task) = next else {
        break;
      };
      task();
      ran += 1;
    }
    ran
  }

  fn pending(&self) -> usize {
    self.tasks.lock().unwrap_or_else(|p| p.into_inner()).len()
  }
}

struct QueuedExecutor {
  tasks: TaskQueue,
  holding: Arc<AtomicBool>,
}

impl DispatcherExecutor for QueuedExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    if self.holding.load(Ordering::SeqCst) {
      self.tasks.lock().unwrap_or_else(|p| p.into_inner()).push_back(task);
    } else {
      task();
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for QueuedDispatcher {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(QueuedExecutor { tasks: self.tasks.clone(), holding: self.holding.clone() })
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(QueuedExecutor { tasks: self.tasks.clone(), holding: self.holding.clone() })
  }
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

fn system_with_dispatcher(dispatcher: QueuedDispatcher) -> ActorSystem {
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(dispatcher), Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(NoOpSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup("AskProtocolDispatcherSpec", Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn observer_timeout_dispatches_pipe_to_and_watcher_on_dispatcher_instead_of_observer_thread() {
  let dispatcher = QueuedDispatcher::default();
  let mut system = system_with_dispatcher(dispatcher.clone());
  dispatcher.hold();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));

  // Case 1: poll_result
  let future_poll = ask_held(&responder);
  let replier_poll = ask_sender.take();
  let (piped_poll, received_poll) = recorder(&mut system, &future_poll.slot);
  let (watcher_poll, watched_poll) = recorder(&mut system, &future_poll.slot);
  future_poll.pipe_to(piped_poll);
  drop(replier_poll.send_system_message(SystemMessage::Watch { watchee: replier_poll.clone(), watcher: watcher_poll }));

  // Case 2: is_completed
  let future_completed = ask_held(&responder);
  let _replier_completed = ask_sender.take();
  let (piped_completed, received_completed) = recorder(&mut system, &future_completed.slot);
  future_completed.pipe_to(piped_completed);

  // Case 3: try_await_result
  let future_await = ask_held(&responder);
  let _replier_await = ask_sender.take();
  let (piped_await, received_await) = recorder(&mut system, &future_await.slot);
  future_await.pipe_to(piped_await);

  advance_manual_clock(TIMEOUT);

  assert!(
    matches!(future_poll.poll_result(task::Waker::noop()), Poll::Ready(Err(AskFailure::AskTimedOut(_)))),
    "poll_result returns AskTimedOut without waiting for piped/watcher handlers"
  );
  assert!(
    received_poll.lock().unwrap().is_empty(),
    "poll_result must not run pipe_to recipient synchronously on observer thread"
  );
  assert!(watched_poll.lock().unwrap().is_empty(), "poll_result must not run watcher synchronously on observer thread");

  assert!(future_completed.is_completed(), "is_completed returns true after deadline");
  assert!(
    received_completed.lock().unwrap().is_empty(),
    "is_completed must not run pipe_to recipient synchronously on observer thread"
  );

  assert!(
    matches!(future_await.try_await_result(dilated(Duration::from_secs(60))), Err(AskFailure::AskTimedOut(_))),
    "try_await_result returns AskTimedOut after deadline"
  );
  assert!(
    received_await.lock().unwrap().is_empty(),
    "try_await_result must not run pipe_to recipient synchronously on observer thread"
  );

  let (piped_after, received_after) = recorder(&mut system, &future_await.slot);
  future_await.pipe_to(piped_after);
  assert!(
    received_after.lock().unwrap().is_empty(),
    "pipe_to after timeout must also dispatch asynchronously on the dispatcher"
  );

  assert!(dispatcher.pending() >= 5, "all timeout deliveries must be queued on the dispatcher");
  dispatcher.drain();

  assert_eq!(received_poll.lock().unwrap().len(), 1);
  assert!(is_timed_out_failure(&received_poll.lock().unwrap()[0].0));
  assert_eq!(watched_poll.lock().unwrap().len(), 1);
  assert_eq!(received_completed.lock().unwrap().len(), 1);
  assert!(is_timed_out_failure(&received_completed.lock().unwrap()[0].0));
  assert_eq!(received_await.lock().unwrap().len(), 1);
  assert!(is_timed_out_failure(&received_await.lock().unwrap()[0].0));
  assert_eq!(received_after.lock().unwrap().len(), 1);
  assert!(is_timed_out_failure(&received_after.lock().unwrap()[0].0));
}

#[test]
fn timeout_watcher_receives_terminated_after_replier_is_dropped_before_dispatch() {
  let dispatcher = QueuedDispatcher::default();
  let mut system = system_with_dispatcher(dispatcher.clone());
  dispatcher.hold();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));

  let future = ask_held(&responder);
  let replier = ask_sender.take();
  let (watcher, watched) = recorder(&mut system, &future.slot);
  drop(replier.send_system_message(SystemMessage::Watch { watchee: replier.clone(), watcher }));
  // Drop all external references to the temporary reply address before timeout
  // and async dispatcher drain so the queued notice must hold its own strong
  // reference to the watched address.
  drop(replier);

  advance_manual_clock(TIMEOUT);
  assert!(
    matches!(future.poll_result(task::Waker::noop()), Poll::Ready(Err(AskFailure::AskTimedOut(_)))),
    "poll_result settles the ask as AskTimedOut"
  );
  assert!(watched.lock().unwrap().is_empty(), "watcher notice must be queued asynchronously on timeout");

  // Drop the AskHandle as well so no external handle retains future.address
  // before the queued watcher notification runs.
  drop(future);
  dispatcher.drain();
  assert_eq!(
    watched.lock().unwrap().len(),
    1,
    "watcher must still receive Terminated even when the replier was dropped before dispatch"
  );
}
