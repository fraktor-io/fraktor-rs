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

//! Port of Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/pattern/extended/ExplicitAskSpec.scala`.
//!
//! `target ? (respondTo => Request(respondTo))` is
//! [`ActorRef::ask_with_reply_to`], and `Await.result` is `try_await_result`.

use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;

const TIMEOUT: Duration = Duration::from_secs(5);

// Original: `case class Request(respondTo: ActorRef)`
struct Request(ActorRef);

// Original: `case class Response(sentFrom: ActorRef)`
#[derive(Debug, PartialEq)]
struct Response(ActorRef);

// Original: `case Request(respondTo) => respondTo ! Response(self)`
struct Responder;

impl Actor for Responder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Request(respond_to)) = message.downcast_ref::<Request>() {
      respond_to.tell(Response(context.self_ref()), context.self_ref());
    };
    Ok(())
  }
}

// "allow to access an explicit reference to actor to respond to"
#[test]
fn allow_to_access_an_explicit_reference_to_actor_to_respond_to() {
  let mut spec = FraktorSpec::new("ExplicitAskSpec");
  let timeout = spec.test_kit_settings().dilated(TIMEOUT);
  let target = spec.system_mut().actor_of(Props::new(|| Responder));
  let future = target.ask_with_reply_to(Request, Timeout::new(timeout));
  let response = future.try_await_result(timeout).expect("the target responds to the explicit reference");
  assert_eq!(response.downcast_ref::<Response>(), Some(&Response(target)));
  spec.terminate();
}

// "work for ActorSelection"
#[test]
fn work_for_actor_selection() {
  let mut spec = FraktorSpec::new("ExplicitAskSpec");
  let timeout = spec.test_kit_settings().dilated(TIMEOUT);
  let target = spec.system_mut().actor_of_named(Props::new(|| Responder), "select-echo").expect("spawn select-echo");
  let selection = spec.system().actor_selection_from_string("/user/select-echo");
  let future = selection.ask_with_reply_to(Request, Timeout::new(timeout));
  let response = future.try_await_result(timeout).expect("the selected target responds to the explicit reference");
  assert_eq!(response.downcast_ref::<Response>(), Some(&Response(target)));
  spec.terminate();
}
