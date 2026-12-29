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

use alloc::string::ToString;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::sync::{Barrier, Mutex};
use std::thread;

use super::{FutureRef, Promise, PromiseFuture, PromiseRef, PromiseRefError};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::error::ActorKilledError;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props, Status};
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::timing::timeout::Timeout;

struct Request {
  reply_to: ActorRef,
}

struct Response;

/// Completes a promise when it gets a `Response` (`PromiseRefSpec.scala:70-72`).
struct Alice(Promise<i32>);

impl Actor for Alice {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.is::<Response>());
    self.0.try_complete(Ok(42)).expect("the first result");
    Ok(())
  }
}

/// Answers each `Request` (`PromiseRefSpec.scala:76-78`).
struct Bob;

impl Actor for Bob {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let request = message.downcast_ref::<Request>().expect("a request");
    request.reply_to.tell(Response, context.self_ref());
    Ok(())
  }
}

fn system() -> ActorSystem {
  ActorSystem::new("PromiseRefSpec", Arc::new(ChannelBoundary::new()))
}

fn promise_ref(system: &ActorSystem) -> PromiseRef<Message> {
  PromiseRef::new(system, Timeout::new(Duration::from_secs(5))).expect("a positive timeout")
}

fn poll<T: Clone>(future: PromiseFuture<T>) -> Poll<super::Completion<T>> {
  pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

/// The messages of the dead letters that `system` publishes from now on.
fn dead_letters(system: &mut ActorSystem) -> Arc<Mutex<Vec<Message>>> {
  let letters = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&letters);
  let listener = system.function_ref("letters", move |_: Option<&ActorRef>, message: Message| {
    let letter = message.downcast_ref::<DeadLetter>().expect("a dead letter");
    sink.lock().unwrap().push(letter.message().clone());
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  letters
}

// The PromiseRef must: work with explicitly constructed PromiseRef's
#[test]
fn work_with_explicitly_constructed_promise_refs() {
  let mut system = system();
  let promise = Promise::new();
  let completed = promise.clone();
  let alice = system.actor_of(Props::new(move || Alice(completed.clone())));
  let promise_ref = PromiseRef::wrap(alice, promise);
  let bob = system.actor_of(Props::new(|| Bob));

  bob.tell(Request { reply_to: promise_ref.actor_ref().clone() }, system.dead_letters());
  system.run_until_idle();

  assert!(matches!(poll(promise_ref.future()), Poll::Ready(Ok(42))));
}

#[test]
fn a_future_ref_ends_with_the_first_message_to_its_address() {
  let system = system();
  let future_ref = FutureRef::new(&system, Timeout::new(Duration::from_secs(5))).expect("a positive timeout");
  assert!(poll(future_ref.future()).is_pending());

  future_ref.clone().actor_ref().tell(7_i32, system.dead_letters());

  let Poll::Ready(Ok(message)) = poll(future_ref.future()) else { panic!("the future has a value") };
  assert_eq!(message.downcast_ref(), Some(&7_i32));
}

#[test]
fn the_error_of_a_zero_timeout_reads_as_in_pekko() {
  let refused = PromiseRef::new(&system(), Timeout::new(Duration::ZERO)).err().expect("a refusal");
  assert_eq!(refused.to_string(), "Timeout length must not be negative, was: Timeout(0ns)");
}

#[test]
fn a_system_that_has_ended_makes_no_address() {
  let mut system = system();
  system.terminate();
  system.run_until_idle();

  let refused = PromiseRef::new(&system, Timeout::new(Duration::from_secs(5))).err().expect("a refusal");

  assert!(matches!(refused, PromiseRefError::Unscheduled(_)), "{refused:?}");
}

// `PromiseActorRef.!` takes a status apart (`AskSupport.scala:621-625`).
#[test]
fn a_status_gives_its_value_or_its_cause() {
  let system = system();
  let (value, failure) = (promise_ref(&system), promise_ref(&system));

  value.actor_ref().tell(Status::success(7_i32), system.dead_letters());
  failure.actor_ref().tell(Status::failure(ActorKilledError::new("on purpose")), system.dead_letters());

  let Poll::Ready(Ok(message)) = poll(value.future()) else { panic!("the future has a value") };
  assert_eq!(message.downcast_ref(), Some(&7_i32));
  let Poll::Ready(Err(cause)) = poll(failure.future()) else { panic!("the future has failed") };
  assert!(cause.is::<ActorKilledError>());
}

// A message whose `tryComplete` fails goes to the dead letters, and none is lost between the
// promise and its address (`AskSupport.scala:626-628`).
#[test]
fn a_message_that_races_with_the_owner_arrives_or_is_a_dead_letter() {
  let mut system = system();
  let letters = dead_letters(&mut system);
  let mut won = 0;
  for round in 0..200_u32 {
    let promise_ref = promise_ref(&system);
    let start = Barrier::new(2);
    let given = thread::scope(|threads| {
      threads.spawn(|| {
        start.wait();
        promise_ref.actor_ref().tell(round, system.dead_letters());
      });
      start.wait();
      promise_ref.promise().try_complete(Ok(Message::new("given"))).is_ok()
    });
    system.run_until_idle();
    won += usize::from(given);
    let Poll::Ready(Ok(result)) = poll(promise_ref.future()) else { panic!("the promise has a value") };
    let letters = letters.lock().unwrap();
    assert_eq!(result.is::<&str>(), given);
    assert_eq!(letters.len(), won, "round {round}");
    assert!(!given || letters.last().and_then(|letter| letter.downcast_ref()) == Some(&round));
  }
}

// The promise holds the end of its address, and the address holds the promise.
#[test]
fn a_promise_with_an_address_is_let_go() {
  /// Counts its owners.
  struct Counted(#[expect(dead_code, reason = "only its count is read")] Arc<()>);

  let owners = Arc::new(());
  let mut system = system();
  let replied = promise_ref(&system);
  replied.actor_ref().tell(Counted(Arc::clone(&owners)), system.dead_letters());
  drop(replied);
  assert_eq!(Arc::strong_count(&owners), 1, "a promise that is completed");

  let pending = promise_ref(&system);
  let kept = Counted(Arc::clone(&owners));
  pending.promise().on_complete(move |_| drop(kept));
  let address = pending.actor_ref().downgrade();
  drop(pending);
  assert_eq!(Arc::strong_count(&owners), 2, "the timeout still completes the promise");
  system.terminate();
  system.run_until_idle();
  drop(system);
  assert!(address.upgrade().is_none(), "the scheduler has let go of its task");
  assert_eq!(Arc::strong_count(&owners), 1, "a promise whose system has ended");
}

#[test]
fn a_promise_takes_one_result() {
  let promise = Promise::default();
  assert!(!promise.is_completed());
  assert!(promise.try_complete(Ok(1)).is_ok());
  let refused = promise.try_complete(Ok(2));
  assert!(matches!(refused, Err(Ok(2))));
  assert!(promise.is_completed());
  assert!(matches!(poll(promise.future()), Poll::Ready(Ok(1))));
}
