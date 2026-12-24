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

//! An ask reserves its deadline on the asked system's scheduler when it
//! starts, whether or not anybody looks at it (#2408, #2475), as
//! `PromiseActorRef.apply` calls `scheduleOnce` before the question is sent
//! (`AskSupport.scala` L728).

use core::task::{Poll, Waker};
use core::time::Duration;
use std::sync::Mutex;
use std::vec::Vec;

use super::super::{AskDeadline, AskFailure, AskHandle, AskSlot};
use super::{is_timed_out_failure, recorder, AskSender, ManualSystem, PAST_TIMEOUT, TIMEOUT};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::timing::timeout::Timeout;

/// An ask on the asked system's manual-clock scheduler that the test never
/// looks at before it says so, with what its recipient knows: the address to
/// reply to.
struct Started {
  rig: ManualSystem,
  responder: ActorRef,
  future: Option<AskHandle>,
  replier: Option<ActorRef>,
  slot: Weak<AskSlot>,
  dead: Arc<Mutex<Vec<DeadLetter>>>,
}

fn result_of(future: &AskHandle) -> Result<Message, AskFailure> {
  match future.poll_result(Waker::noop()) {
    | Poll::Ready(result) => result,
    | Poll::Pending => panic!("the ask has not ended"),
  }
}

impl Started {
  fn new() -> Self {
    let mut rig = ManualSystem::new("AskStartDeadlineSpec");
    let dead = Arc::new(Mutex::new(Vec::new()));
    let letters = dead.clone();
    let listener = rig.system.function_ref("letters", move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        letters.lock().unwrap().push(letter.clone());
      }
    });
    assert!(rig.system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
    let sender = AskSender::default();
    let captured = sender.clone();
    let responder =
      rig.system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| captured.set(sender));
    let deadline = AskDeadline::from_timeout(Timeout::new(TIMEOUT), &responder, "&str", None);
    let future = responder.start_ask_with("responder", deadline, |replier| responder.tell("question", replier));
    rig.drive();
    let slot = Arc::downgrade(&future.slot);
    let replier = Some(sender.take());
    Self { rig, responder, future: Some(future), replier, slot, dead }
  }

  fn reply(&mut self, text: &'static str) {
    self.replier.as_ref().expect("the recipient kept the address").tell(text, self.responder.clone());
    self.rig.system.run_until_idle();
  }

  fn result(&self) -> Result<Message, AskFailure> {
    result_of(self.future.as_ref().expect("the future is held"))
  }

  fn assert_released(mut self) {
    assert_eq!(self.rig.armed(), 0, "no reservation is left");
    self.future = None;
    self.replier = None;
    self.dead.lock().unwrap().clear();
    assert!(self.slot.upgrade().is_none(), "nothing keeps the ended ask alive");
  }
}

#[test]
fn an_ask_nobody_looks_at_times_out_and_its_late_reply_is_a_dead_letter() {
  let mut ask = Started::new();
  assert_eq!(ask.rig.armed(), 1, "the start of the ask reserves its deadline");

  ask.rig.clock.advance(PAST_TIMEOUT);
  ask.rig.drive();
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
  ask.rig.clock.advance(Duration::from_millis(500));
  ask.rig.drive();
  assert_eq!(ask.rig.armed(), 1, "the deadline has not come");
  ask.reply("in time");
  assert_eq!(ask.rig.armed(), 0, "the reply cancels the reservation");
  ask.rig.clock.advance(PAST_TIMEOUT);
  ask.rig.drive();

  assert!(matches!(ask.result(), Ok(reply) if reply.downcast_ref::<&str>() == Some(&"in time")));
  assert!(ask.dead.lock().unwrap().is_empty(), "the reply is no dead letter");
  ask.assert_released();
}

#[test]
fn a_reply_past_the_deadline_but_before_the_scheduler_runs_completes_the_ask() {
  let mut ask = Started::new();
  ask.rig.clock.advance(PAST_TIMEOUT);
  assert!(!ask.future.as_ref().unwrap().is_completed(), "looking past the deadline does not expire the ask");
  ask.reply("before the timer");
  ask.rig.drive();

  assert!(matches!(ask.result(), Ok(reply) if reply.downcast_ref::<&str>() == Some(&"before the timer")));
  assert!(ask.dead.lock().unwrap().is_empty(), "the reply is no dead letter");
  ask.assert_released();
}

#[test]
fn a_dropped_ask_ends_at_its_deadline() {
  let mut ask = Started::new();
  ask.future = None;
  assert_eq!(ask.rig.armed(), 1, "dropping the future does not cancel the deadline");

  ask.rig.clock.advance(PAST_TIMEOUT);
  ask.rig.drive();
  assert_eq!(ask.rig.armed(), 0, "the deadline ran");
  ask.reply("after drop");

  let letters: Vec<Message> = ask.dead.lock().unwrap().iter().map(|letter| letter.message().clone()).collect();
  assert_eq!(letters.len(), 1, "the reply after timeout goes to dead letters");
  ask.assert_released();
}

#[test]
fn the_callback_of_a_dropped_ask_gets_its_timeout() {
  let mut ask = Started::new();
  let (recipient, received) = recorder(&mut ask.rig.system, &ask.future.as_ref().unwrap().slot);
  ask.future.as_ref().unwrap().pipe_to(recipient);
  ask.future = None;

  ask.rig.clock.advance(PAST_TIMEOUT);
  ask.rig.drive();
  ask.rig.system.run_until_idle();

  let received = received.lock().unwrap();
  assert_eq!(received.len(), 1, "the piped recipient gets the timeout");
  assert!(is_timed_out_failure(&received[0].0));
  assert!(received[0].1, "the reply slot lock is free when the piped recipient runs");
  drop(received);
  ask.assert_released();
}

#[test]
fn a_reply_to_a_dropped_ask_cancels_the_reservation() {
  let mut ask = Started::new();
  ask.future = None;
  ask.reply("answered");
  ask.assert_released();
}

#[test]
fn a_stop_of_the_address_cancels_the_reservation() {
  let mut ask = Started::new();
  let replier = ask.replier.as_ref().unwrap().clone();
  drop(replier.send_system_message(SystemMessage::Terminate));
  drop(replier);
  ask.rig.system.run_until_idle();
  assert_eq!(ask.rig.armed(), 0, "stopping the reply address cancels the reservation");
  ask.assert_released();
}

#[test]
fn the_end_of_the_asked_system_discards_the_reservation() {
  let mut ask = Started::new();
  drop(ask.rig.system.terminate());
  ask.rig.system.run_until_idle();
  assert_eq!(ask.rig.armed(), 0, "closing the scheduler discards pending ask deadlines");
  assert!(!ask.future.as_ref().unwrap().is_completed(), "terminating the system leaves a pending ask pending");
  ask.assert_released();
}

#[test]
fn an_ask_without_a_deadline_reserves_nothing() {
  let mut rig = ManualSystem::new("AskNoDeadlineSpec");
  let responder = rig.system.function_ref("responder", |_: Option<&ActorRef>, _: Message| {});
  let _future =
    responder.start_ask_with("responder", AskDeadline::Unspecified, |replier| responder.tell("question", replier));
  assert_eq!(rig.armed(), 0, "an ask without a deadline reserves nothing on the scheduler");
}
