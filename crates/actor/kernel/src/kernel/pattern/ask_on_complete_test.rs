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

//! Tests of [`AskFuture::on_complete`](super::super::AskFuture::on_complete),
//! which gives an ask's outcome to the actor that asked, as the callback that
//! Pekko's `pipeToSelf` registers with `ExecutionContext.parasitic` does
//! (`ActorContextImpl.scala:281-283`, #2682).

use alloc::format;
use alloc::vec::Vec;
use core::time::Duration;
use std::string::{String, ToString};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

use super::{system, AskSender, Sink};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::pattern::AskError;
use crate::kernel::sync::Arc as SharedArc;
use crate::kernel::tests::{report_that_leaves, FailingReports, REPORT_OF_REFUSAL};
use crate::kernel::timing::timeout::Timeout;

/// The outcomes that callbacks got, in the order in which they ran.
#[derive(Clone, Default)]
struct Outcomes(Arc<Mutex<Vec<String>>>);

impl Outcomes {
  /// A callback that records its outcome behind `name`.
  fn callback(&self, name: &'static str) -> impl FnOnce(Result<Message, AskError>) + Send + 'static {
    let recorded = Arc::clone(&self.0);
    move |outcome| {
      let outcome = match outcome {
        | Ok(reply) => reply.downcast_ref::<&str>().expect("a reply of the test").to_string(),
        | Err(error) => error.to_string(),
      };
      recorded.lock().unwrap().push(format!("{name}: {outcome}"));
    }
  }

  fn recorded(&self) -> Vec<String> {
    self.0.lock().unwrap().clone()
  }
}

/// A recipient that keeps the sender of each question, so the test replies
/// when it chooses.
fn responder(system: &mut ActorSystem) -> (ActorRef, AskSender) {
  let asker = AskSender::default();
  let captured = asker.clone();
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| captured.set(sender));
  (responder, asker)
}

#[test]
fn a_callback_has_run_when_the_reply_returns_although_the_future_is_gone() {
  let mut system = system();
  let (responder, asker) = responder(&mut system);
  let outcomes = Outcomes::default();
  responder.ask("question").on_complete(outcomes.callback("callback"));
  assert!(outcomes.recorded().is_empty(), "the ask has no outcome yet");

  asker.take().tell("reply", responder);

  assert_eq!(outcomes.recorded(), ["callback: reply"]);
}

#[test]
fn a_callback_registered_after_the_outcome_runs_at_once() {
  let mut system = system();
  let (responder, asker) = responder(&mut system);
  let outcomes = Outcomes::default();
  let future = responder.ask("question");
  asker.take().tell("reply", responder);

  future.on_complete(outcomes.callback("first"));
  assert_eq!(outcomes.recorded(), ["first: reply"]);
  future.on_complete(outcomes.callback("second"));

  assert_eq!(outcomes.recorded(), ["first: reply", "second: reply"]);
}

#[test]
fn every_callback_gets_the_outcome_although_one_of_them_panics() {
  let mut system = system();
  let (responder, asker) = responder(&mut system);
  let outcomes = Outcomes::default();
  let future = responder.ask("question");
  future.on_complete(outcomes.callback("first"));
  future.on_complete(|_| panic!("a callback fails"));
  future.on_complete(outcomes.callback("last"));

  asker.take().tell("reply", responder);

  assert_eq!(outcomes.recorded(), ["first: reply", "last: reply"]);
}

// No lock of the ask is held while a callback runs.
#[test]
fn a_callback_can_register_another_one_and_ask_again() {
  let mut system = system();
  let (responder, asker) = responder(&mut system);
  let outcomes = Outcomes::default();
  let future = Arc::new(responder.ask("question"));
  let (own, next) = (Arc::clone(&future), responder.clone());
  let [outer, inner, again] = ["outer", "inner", "again"].map(|name| outcomes.callback(name));
  future.on_complete(move |outcome| {
    outer(outcome);
    own.on_complete(inner);
    next.ask("another question").on_complete(again);
  });

  asker.take().tell("reply", responder.clone());
  assert_eq!(outcomes.recorded(), ["outer: reply", "inner: reply"]);
  asker.take().tell("another reply", responder);

  assert_eq!(outcomes.recorded(), ["outer: reply", "inner: reply", "again: another reply"]);
}

// `PromiseActorRef` stops before its result reaches the asker's actor, so a
// message to it is a dead letter by then (`AskSupport.scala:615-630, 742-745`).
#[test]
fn the_reply_address_has_ended_when_a_callback_runs() {
  let mut system = system();
  let (responder, asker) = responder(&mut system);
  let letters = Sink::default();
  let letter_sink = letters.clone();
  let listener =
    system.function_ref("letters", move |_: Option<&ActorRef>, message: Message| letter_sink.record(message));
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  let future = responder.ask("question");
  let reply_to = asker.take();
  let (late, sender) = (reply_to.clone(), responder.clone());
  future.on_complete(move |_| late.tell("from the callback", sender));

  reply_to.tell("reply", responder);

  let letters = letters.take();
  assert_eq!(letters.len(), 1);
  let letter = letters[0].downcast_ref::<DeadLetter>().expect("a dead letter");
  assert_eq!(letter.message().downcast_ref::<&str>(), Some(&"from the callback"));
  assert_eq!(letter.recipient(), &reply_to);
}

#[test]
fn a_callback_gets_each_failure_of_the_ask() {
  let mut system = system();
  let (responder, asker) = responder(&mut system);
  let outcomes = Outcomes::default();

  let stopped = responder.ask("question");
  stopped.on_complete(outcomes.callback("stopped"));
  let reply_to = asker.take();
  system.stop(&reply_to);
  system.run_until_idle();
  responder.ask_with_timeout("question", Timeout::new(Duration::ZERO)).on_complete(outcomes.callback("not sent"));
  system.dead_letters().ask("question").on_complete(outcomes.callback("terminated"));

  let failures = outcomes.recorded();
  assert_eq!(failures.len(), 3, "{failures:?}");
  assert_eq!(failures[0], "stopped: Stopped");
  assert!(failures[1].starts_with("not sent: Timeout length must be positive"), "{failures:?}");
  assert!(failures[2].starts_with("terminated: Recipient ["), "{failures:?}");
}

#[test]
fn a_callback_registered_while_the_reply_comes_runs_once() {
  let mut system = system();
  let (responder, asker) = responder(&mut system);
  for _ in 0..200 {
    let outcomes = Outcomes::default();
    let future = responder.ask("question");
    let reply_to = asker.take();
    let start = Barrier::new(2);
    thread::scope(|threads| {
      threads.spawn(|| {
        start.wait();
        reply_to.tell("reply", responder.clone());
      });
      start.wait();
      future.on_complete(outcomes.callback("callback"));
    });
    assert_eq!(outcomes.recorded(), ["callback: reply"]);
  }
}

/// The refusal is reported inside `Promise.success`, which the `!` of the actor that replies calls.
/// So the throw of the log handler leaves that `!`, and the ask has its reply all the same.
#[test]
fn a_report_that_panics_for_a_refused_callback_leaves_the_call_that_replies() {
  let mut system = system();
  let (responder, asker) = responder(&mut system);
  let outcomes = Outcomes::default();
  let refusing = SharedArc::new(FailingReports::refusing());
  responder.ask("question").into_on_complete_on(refusing.clone(), outcomes.callback("refused"));

  assert_eq!(report_that_leaves(|| asker.take().tell("reply", responder)), REPORT_OF_REFUSAL);

  assert_eq!(refusing.submissions(), 1);
  assert!(outcomes.recorded().is_empty());
}

/// `onComplete` submits the callback itself when the future has its result.
#[test]
fn a_report_that_panics_for_a_refused_callback_leaves_the_call_that_registers_it() {
  let mut system = system();
  let (responder, asker) = responder(&mut system);
  let outcomes = Outcomes::default();
  let future = responder.ask("question");
  asker.take().tell("reply", responder);
  let refusing = SharedArc::new(FailingReports::refusing());

  let left = report_that_leaves(|| future.into_on_complete_on(refusing, outcomes.callback("refused")));

  assert_eq!(left, REPORT_OF_REFUSAL);
  assert!(outcomes.recorded().is_empty());
}
