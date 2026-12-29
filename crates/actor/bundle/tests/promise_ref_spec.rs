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

//! Ported from Pekko's `org.apache.pekko.pattern.PromiseRefSpec`
//! (`actor-tests/src/test/scala/org/apache/pekko/pattern/PromiseRefSpec.scala`).
//!
//! The case for `PromiseRef.wrap`, which is `private[pekko]`, is
//! `work_with_explicitly_constructed_promise_refs` in the kernel's `promise_ref_test.rs`.

use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::promise_ref::{PromiseFuture, PromiseRef, PromiseRefError};
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

struct Request {
  reply_to: ActorRef,
}

#[derive(Debug, PartialEq)]
struct Response;

#[derive(Debug, PartialEq)]
struct FirstMessage;

#[derive(Debug, PartialEq)]
struct SecondMessage;

/// Answers each `Request` at its reply address.
struct Responder;

impl Actor for Responder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<Request>() {
      | Some(request) => request.reply_to.tell(Response, context.self_ref()),
      | None => context.unhandled(message),
    }
    Ok(())
  }
}

fn five_seconds() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

/// `Await.result(future, 5.seconds)`.
fn await_result(spec: &mut FraktorSpec, future: PromiseFuture<Message>) -> Message {
  spec.test_kit_mut().await_cond(|| future.is_completed(), five_seconds());
  match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(result) => result.expect("the promise has a value"),
    | Poll::Pending => panic!("a completed promise has a result"),
  }
}

// The PromiseRef must: complete promise with received message
#[test]
fn complete_promise_with_received_message() {
  let mut spec = FraktorSpec::new("PromiseRefSpec");
  let promise_ref = PromiseRef::new(spec.system(), Timeout::new(five_seconds())).expect("a positive timeout");
  let target = spec.system_mut().actor_of(Props::new(|| Responder));

  target.tell(Request { reply_to: promise_ref.actor_ref().clone() }, spec.test_actor());

  assert_eq!(await_result(&mut spec, promise_ref.future()).downcast_ref(), Some(&Response));
}

// The PromiseRef must: throw IllegalArgumentException on negative timeout
//
// A `Duration` is never negative. Zero is what is left of the check `length > 0`
// (`PromiseRef.scala:166`).
#[test]
fn throw_illegal_argument_exception_on_negative_timeout() {
  let spec = FraktorSpec::new("PromiseRefSpec");
  let refused = PromiseRef::new(spec.system(), Timeout::new(Duration::ZERO)).err();
  assert!(matches!(refused, Some(PromiseRefError::NonPositiveTimeout(_))), "{refused:?}");
}

// The PromiseRef must: receive only one message
#[test]
fn receive_only_one_message() {
  let mut spec = FraktorSpec::new("PromiseRefSpec");
  let mut dead_listener = TestProbe::new(spec.system_mut());
  spec.system().event_stream().subscribe(Some(dead_listener.ref_handle()), EventClass::of::<DeadLetter>());
  let promise_ref = PromiseRef::new(spec.system(), Timeout::new(five_seconds())).expect("a positive timeout");
  let test_actor = spec.test_actor();

  promise_ref.actor_ref().tell(FirstMessage, test_actor.clone());
  assert_eq!(await_result(&mut spec, promise_ref.future()).downcast_ref(), Some(&FirstMessage));

  promise_ref.actor_ref().tell(SecondMessage, test_actor);
  let dead_letter = dead_listener.expect_msg_type::<DeadLetter>();
  assert_eq!(dead_letter.message().downcast_ref(), Some(&SecondMessage));
}
