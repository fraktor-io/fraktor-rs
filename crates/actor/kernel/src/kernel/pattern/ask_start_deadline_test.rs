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

//! An ask reserves its deadline when it starts, whether or not anybody looks
//! at it (#2408), as `PromiseActorRef.apply` calls `scheduleOnce` before the
//! question is sent (`AskSupport.scala` L728): on the hand-moved clock and
//! timer, a reply on each side of the deadline, and every end of the ask or
//! of its system, which leaves no reservation and nothing kept alive.

use core::cell::{Cell, RefCell};
use core::task::{Poll, Waker};
use core::time::Duration;
use std::boxed::Box;
use std::panic;
use std::string::String;
use std::sync::mpsc::{self, TryRecvError};
use std::sync::{Barrier, Mutex};
use std::thread;
use std::thread_local;
use std::vec::Vec;

use super::super::{
  AskDeadline, AskDeadlineWithSystem, AskFailure, AskHandle, AskSlot, AskTimer, SystemBoundDeadline, TimerCancel,
  TimerDecision,
};
use super::{ask_held, is_timed_out_failure, recorder, system, AskSender, TIMEOUT};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::{
  advance_manual_clock, armed_decisions, decide_due_decisions, manual_deadline, run_due_decisions, MANUAL_ASK_TIMER,
};

const TICK: Duration = Duration::from_nanos(1);

/// An ask on the manual timer that the test never looks at before it says so,
/// with what its recipient knows: the address to reply to.
struct Started {
  system: ActorSystem,
  responder: ActorRef,
  future: Option<AskHandle>,
  replier: Option<ActorRef>,
  slot: Weak<AskSlot>,
  dead: Arc<Mutex<Vec<DeadLetter>>>,
}

/// The result of an ask that has ended. It is read without a wait, whose limit
/// is on the host's clock and not on the manual one.
fn result_of(future: &AskHandle) -> Result<Message, AskFailure> {
  match future.poll_result(Waker::noop()) {
    | Poll::Ready(result) => result,
    | Poll::Pending => panic!("the ask has not ended"),
  }
}

impl Started {
  fn new() -> Self {
    let mut system = system();
    let dead = Arc::new(Mutex::new(Vec::new()));
    let letters = dead.clone();
    let listener = system.function_ref("letters", move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        letters.lock().unwrap().push(letter.clone());
      }
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
    let sender = AskSender::default();
    let captured = sender.clone();
    let responder =
      system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));
    let future = ask_held(&responder);
    let slot = Arc::downgrade(&future.slot);
    let replier = Some(sender.take());
    Self { system, responder, future: Some(future), replier, slot, dead }
  }

  fn reply(&mut self, text: &'static str) {
    self.replier.as_ref().expect("the recipient kept the address").tell(text, self.responder.clone());
    self.system.run_until_idle();
  }

  fn result(&self) -> Result<Message, AskFailure> {
    result_of(self.future.as_ref().expect("the future is held"))
  }

  fn assert_released(mut self) {
    assert_eq!(armed_decisions(), 0, "no reservation is left");
    self.future = None;
    self.replier = None;
    // A dead letter names the address it was sent to, and so keeps it.
    self.dead.lock().unwrap().clear();
    assert!(self.slot.upgrade().is_none(), "nothing keeps the ended ask alive");
  }
}

#[test]
fn an_ask_nobody_looks_at_times_out_and_its_late_reply_is_a_dead_letter() {
  let mut ask = Started::new();
  assert_eq!(armed_decisions(), 1, "the start of the ask reserves its deadline");

  advance_manual_clock(TIMEOUT);
  run_due_decisions();
  advance_manual_clock(TIMEOUT * 2);
  ask.reply("late");

  assert!(matches!(ask.result(), Err(AskFailure::AskTimedOut(_))), "the deadline came before the reply");
  let letters: Vec<Message> = ask.dead.lock().unwrap().iter().map(|letter| letter.message().clone()).collect();
  assert_eq!(letters.len(), 1, "the late reply is one dead letter");
  assert_eq!(letters[0].downcast_ref::<&str>(), Some(&"late"));
  ask.assert_released();
}

#[test]
fn a_reply_just_before_the_deadline_completes_the_ask_and_cancels_the_reservation() {
  let mut ask = Started::new();
  advance_manual_clock(TIMEOUT - TICK);
  run_due_decisions();
  assert_eq!(armed_decisions(), 1, "the deadline has not come");
  ask.reply("in time");
  assert_eq!(armed_decisions(), 0, "the reply cancels the reservation");
  advance_manual_clock(TIMEOUT);
  run_due_decisions();

  assert!(matches!(ask.result(), Ok(reply) if reply.downcast_ref::<&str>() == Some(&"in time")));
  assert!(ask.dead.lock().unwrap().is_empty(), "the reply is no dead letter");
  ask.assert_released();
}

#[test]
fn a_reply_past_the_deadline_but_before_the_timer_runs_completes_the_ask() {
  let mut ask = Started::new();
  advance_manual_clock(TIMEOUT);
  ask.reply("before the timer");
  run_due_decisions();

  assert!(matches!(ask.result(), Ok(reply) if reply.downcast_ref::<&str>() == Some(&"before the timer")));
  assert!(ask.dead.lock().unwrap().is_empty(), "the reply is no dead letter");
  ask.assert_released();
}

#[test]
fn a_dropped_ask_ends_at_its_deadline() {
  let mut ask = Started::new();
  ask.future = None;
  assert_eq!(armed_decisions(), 1, "dropping the future does not cancel the ask, as in Pekko");
  assert!(ask.slot.upgrade().is_some(), "the reservation keeps the ask until its deadline");

  advance_manual_clock(TIMEOUT);
  run_due_decisions();
  ask.reply("late");

  assert_eq!(ask.dead.lock().unwrap().len(), 1, "the address of the dropped ask closed at the deadline");
  ask.assert_released();
}

// The typed `ctx.ask` keeps no handle on its ask: the callback alone waits
// for the outcome (`ActorContextImpl.scala:230-234, 281-283`).
#[test]
fn the_callback_of_a_dropped_ask_gets_its_timeout() {
  let mut ask = Started::new();
  let (outcome, given) = mpsc::channel();
  let callback = Box::new(move |result| outcome.send(result).expect("the test waits for the outcome"));
  ask.future.take().expect("the ask is held").on_settle(callback);

  advance_manual_clock(TIMEOUT - TICK);
  run_due_decisions();
  assert!(given.try_recv().is_err(), "the deadline has not come");
  advance_manual_clock(TICK);
  run_due_decisions();

  assert!(matches!(given.try_recv(), Ok(Err(AskFailure::AskTimedOut(_)))));
  assert!(given.try_recv().is_err(), "the callback and what it holds are gone");
  ask.assert_released();
}

// Pekko's scheduler drops the timeout at its close, and the promise stays
// pending (`LightArrayRevolverScheduler.scala:188-210`).
#[test]
fn a_callback_without_an_outcome_goes_with_the_reply_address() {
  let mut ask = Started::new();
  let (outcome, given) = mpsc::channel();
  let callback = Box::new(move |result| outcome.send(result).expect("the test waits for the outcome"));
  ask.future.take().expect("the ask is held").on_settle(callback);

  drop(ask.system.terminate_and_run());
  advance_manual_clock(TIMEOUT);
  run_due_decisions();
  assert_eq!(given.try_recv().err(), Some(TryRecvError::Empty), "the recipient can still reply");
  ask.replier = None;

  assert_eq!(given.try_recv().err(), Some(TryRecvError::Disconnected), "nobody can reply any more");
  ask.assert_released();
}

#[test]
fn a_reply_to_a_dropped_ask_cancels_the_reservation() {
  let mut ask = Started::new();
  ask.future = None;
  ask.reply("nobody reads it");

  assert!(ask.dead.lock().unwrap().is_empty(), "the reply completed the ask");
  ask.assert_released();
}

#[test]
fn a_stop_of_the_address_cancels_the_reservation() {
  let mut ask = Started::new();
  let address = ask.replier.clone().expect("the recipient kept the address");
  ask.system.stop(&address);
  drop(address);
  ask.system.run_until_idle();

  assert!(matches!(ask.result(), Err(AskFailure::Failed(_))), "the stop fails the ask");
  ask.assert_released();
}

#[test]
fn the_end_of_the_asked_system_cancels_the_reservation() {
  let mut ask = Started::new();
  drop(ask.system.terminate_and_run());
  assert_eq!(armed_decisions(), 0, "the termination cancels the reservation");
  advance_manual_clock(TIMEOUT);
  run_due_decisions();
  assert!(!ask.future.as_ref().expect("held").is_completed(), "an ask pending at the termination never expires");
  ask.assert_released();
}

#[test]
fn a_question_that_panics_on_its_way_out_leaves_no_reservation() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let deadline = manual_deadline(TIMEOUT, &responder, "&str");
  let started = panic::catch_unwind(panic::AssertUnwindSafe(|| {
    responder.start_ask_with("responder", deadline, MANUAL_ASK_TIMER, |_| panic!("the question panics"))
  }));
  assert!(started.is_err(), "the panic reaches the asker");
  assert_eq!(armed_decisions(), 0, "the ask that sent nothing keeps no reservation");
}

#[test]
fn an_ask_without_a_deadline_reserves_nothing() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = responder.start_ask_with("responder", AskDeadline::Unspecified, MANUAL_ASK_TIMER, |replier| {
    responder.tell("question", replier);
  });
  let (recipient, _received) = recorder(&mut system, &future.slot);
  future.pipe_to(recipient);
  assert!(!future.is_completed());
  assert_eq!(armed_decisions(), 0);
}

#[test]
fn a_look_reserves_no_second_deadline() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask_held(&responder);
  let (recipient, received) = recorder(&mut system, &future.slot);
  future.pipe_to(recipient);
  assert!(!future.is_completed());
  assert_eq!(armed_decisions(), 1, "the ask has the one reservation of its start");

  advance_manual_clock(TIMEOUT);
  run_due_decisions();
  let received = received.lock().unwrap();
  assert_eq!(received.len(), 1);
  assert!(is_timed_out_failure(&received[0].0));
}

/// A timer whose deadlines never come: it drops each decision at once.
const NEVER: AskTimer = AskTimer { schedule_after: never, now: MANUAL_ASK_TIMER.now };

fn never(_delay: Duration, decide: TimerDecision) -> TimerCancel {
  drop(decide);
  Box::new(|| {})
}

#[test]
fn an_ask_whose_timer_never_runs_is_released_with_its_future() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let deadline = manual_deadline(TIMEOUT, &responder, "&str");
  let future = responder.start_ask_with("responder", deadline, NEVER, |replier| responder.tell("question", replier));
  let slot = Arc::downgrade(&future.slot);
  assert!(!future.is_completed());
  drop(future);
  assert!(slot.upgrade().is_none(), "the ask holds no way back to itself");
}

/// An ask on `timer` and a host without a wait clock.
fn ask_without_a_clock_on(responder: &ActorRef, timer: AskTimer) -> AskHandle {
  let deadline = AskDeadline::on_clock(None, TIMEOUT, AskTimeoutException::new(String::from("timed out")));
  responder.start_ask_with("responder", deadline, timer, |replier| responder.tell("question", replier))
}

/// An ask on a host without a wait clock, whose timer the test runs.
fn ask_without_a_clock(responder: &ActorRef) -> AskHandle {
  ask_without_a_clock_on(responder, MANUAL_ASK_TIMER)
}

#[test]
fn without_a_wait_clock_only_the_timer_ends_the_ask() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask_without_a_clock(&responder);
  assert_eq!(armed_decisions(), 1, "the timer needs no clock of the host");
  assert!(!future.is_completed(), "a look does not take the missing clock for a deadline that passed");

  advance_manual_clock(TIMEOUT);
  assert!(!future.is_completed(), "a look cannot tell that the deadline passed");
  run_due_decisions();
  assert!(matches!(result_of(&future), Err(AskFailure::AskTimedOut(_))));
  assert_eq!(armed_decisions(), 0);
}

#[test]
fn without_a_wait_clock_a_reply_before_the_timer_completes_the_ask() {
  let mut system = system();
  let sender = AskSender::default();
  let captured = sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));
  let future = ask_without_a_clock(&responder);
  sender.take().tell("reply", responder);

  assert_eq!(armed_decisions(), 0, "the reply cancels the reservation");
  assert!(matches!(result_of(&future), Ok(reply) if reply.downcast_ref::<&str>() == Some(&"reply")));
}

#[test]
fn a_system_that_ends_after_the_timers_decision_does_not_take_the_timeout_back() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let future = ask_without_a_clock(&responder);
  advance_manual_clock(TIMEOUT);
  let deliveries = decide_due_decisions();
  assert_eq!(deliveries.len(), 1, "the timer decided that the deadline came");

  drop(system.terminate_and_run());
  for delivery in deliveries {
    delivery();
  }
  assert!(matches!(result_of(&future), Err(AskFailure::AskTimedOut(_))));
}

#[test]
fn a_reply_between_the_timers_decision_and_its_delivery_completes_the_ask() {
  let mut system = system();
  let sender = AskSender::default();
  let captured = sender.clone();
  let responder =
    system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));
  let future = ask_without_a_clock(&responder);
  advance_manual_clock(TIMEOUT);
  let deliveries = decide_due_decisions();
  sender.take().tell("reply", responder);
  for delivery in deliveries {
    delivery();
  }
  assert!(matches!(result_of(&future), Ok(reply) if reply.downcast_ref::<&str>() == Some(&"reply")));
}

static PARKED: Mutex<Option<TimerDecision>> = Mutex::new(None);

/// A timer of a host without a wait clock, whose decision and delivery the test
/// runs on the threads it chooses.
const PARKING: AskTimer = AskTimer { schedule_after: park, now: no_clock };

fn no_clock() -> Duration {
  Duration::ZERO
}

fn park(_delay: Duration, decide: TimerDecision) -> TimerCancel {
  *PARKED.lock().unwrap() = Some(decide);
  Box::new(|| {})
}

/// The delivery of a decided timeout and the end of the asked system run on
/// two threads. Whichever comes first, the ask has a result.
#[test]
fn a_delivery_that_meets_the_end_of_the_system_leaves_the_ask_with_its_timeout() {
  const ASKS: usize = 2_000;
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let (mut closed_without_a_result, mut still_pending) = (0, 0);
  for _ in 0..ASKS {
    let future = ask_without_a_clock_on(&responder, PARKING);
    let decide = PARKED.lock().unwrap().take().expect("the ask reserved its deadline");
    let delivery = decide().expect("the pending ask expires");
    let bound = AskDeadlineWithSystem(Arc::downgrade(future.reply.as_ref().expect("the ask has a reply address")));
    let start = Barrier::new(2);
    thread::scope(|scope| {
      scope.spawn(|| {
        start.wait();
        delivery();
      });
      start.wait();
      if let Some(expire) = bound.end_with_system() {
        expire();
      }
    });
    match panic::catch_unwind(panic::AssertUnwindSafe(|| future.poll_result(Waker::noop()))) {
      | Ok(Poll::Ready(result)) => assert!(matches!(result, Err(AskFailure::AskTimedOut(_)))),
      | Ok(Poll::Pending) => still_pending += 1,
      | Err(_) => closed_without_a_result += 1,
    }
  }
  assert_eq!((closed_without_a_result, still_pending), (0, 0), "asks (closed without a result, still pending)");
}

/// What a test lets happen while its ask reserves its deadline.
type Meanwhile = Box<dyn FnOnce(TimerDecision)>;

thread_local! {
  /// What happens while the timer of [`MEETS`] reserves a deadline.
  static MEANWHILE: RefCell<Option<Meanwhile>> = const { RefCell::new(None) };
  static CANCELS: Cell<usize> = const { Cell::new(0) };
}

/// A timer whose reservation meets what the test left in `MEANWHILE`, before
/// the ask can keep what cancels it.
const MEETS: AskTimer = AskTimer { schedule_after: meet, now: no_clock };

fn meet(_delay: Duration, decide: TimerDecision) -> TimerCancel {
  let meanwhile = MEANWHILE.with(|meanwhile| meanwhile.borrow_mut().take()).expect("the test says what happens");
  meanwhile(decide);
  Box::new(|| CANCELS.with(|cancels| cancels.set(cancels.get() + 1)))
}

#[test]
fn a_timeout_that_runs_while_it_is_reserved_ends_the_ask_and_keeps_nothing() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  MEANWHILE.with(|meanwhile| {
    *meanwhile.borrow_mut() = Some(Box::new(|decide| decide().expect("the pending ask expires")()));
  });
  let future = ask_without_a_clock_on(&responder, MEETS);

  assert!(matches!(result_of(&future), Err(AskFailure::AskTimedOut(_))));
  assert_eq!(CANCELS.with(Cell::get), 1, "the ended ask lets go of its reservation");
  assert!(future.slot.with(|state| state.temp.is_none()), "the ended ask lets go of its /temp registration");
}

#[test]
fn a_system_that_ends_while_the_deadline_is_reserved_leaves_no_reservation() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  MEANWHILE.with(|meanwhile| {
    *meanwhile.borrow_mut() = Some(Box::new(move |_decide| drop(system.terminate_and_run())));
  });
  let future = ask_without_a_clock_on(&responder, MEETS);

  assert_eq!(CANCELS.with(Cell::get), 1, "the ask of the ended system cancels its reservation");
  assert!(!future.is_completed(), "an ask pending at the termination never expires");
}
