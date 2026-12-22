// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/ActorRefSinkSpec.scala` (#1898).

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod actor_stream_probe;
  mod test_system;
  mod test_time;

  pub(super) use actor_probe::ActorProbe;
  pub(super) use actor_stream_probe::ActorStreamProbe;
  pub(super) use test_system::TestSystem;
  use test_time::TestTime;
}

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_stream_kernel::kernel::{actor_interop::ActorRefSink, attributes::Attributes, error::StreamError};
use support::{ActorProbe, ActorStreamProbe, TestSystem};

// ActorRefSinkSpec.scala:25-29 — forwards every message to `target`.
struct Fw {
  target: ActorRef,
}

impl Actor for Fw {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.target.forward(message, context);
    Ok(())
  }
}

fn actor_ref_sink(target: ActorRef) -> Box<ActorRefSink<i32>> {
  Box::new(ActorRefSink::new(target, Message::new("done"), |_error: StreamError| Message::new("failure")))
}

#[test]
fn send_the_elements_to_the_actor_ref() {
  let (mut system, supervisor) = TestSystem::start("ActorRefSinkSpec-send");
  let mut test_actor = ActorProbe::new(&mut system);
  let mut upstream =
    ActorStreamProbe::<i32, ()>::sink(&supervisor, actor_ref_sink(test_actor.reference()), &Attributes::none());
  for n in 1..=3 {
    upstream.expect_request().send_next(n);
  }
  upstream.send_complete();
  test_actor.expect_msg(1_i32);
  test_actor.expect_msg(2_i32);
  test_actor.expect_msg(3_i32);
  test_actor.expect_msg("done");
}

#[test]
fn cancel_stream_when_actor_terminates() {
  let (mut system, supervisor) = TestSystem::start("ActorRefSinkSpec-cancel");
  let mut test_actor = ActorProbe::new(&mut system);
  let target = test_actor.reference();
  let fw = system.actor_of(Props::new(move || Fw { target: target.clone() }));
  let mut publisher = ActorStreamProbe::<i32, ()>::sink(&supervisor, actor_ref_sink(fw.clone()), &Attributes::none());
  publisher.expect_request().send_next(1);
  test_actor.expect_msg(1_i32);
  let other = system.actor_of(Props::empty());
  test_actor.watch(&other);
  system.stop(&other);
  test_actor.expect_terminated(&other);
  publisher.expect_request().send_next(2);
  test_actor.expect_msg(2_i32);
  system.stop(&fw);
  publisher.expect_cancellation();
}

#[test]
fn sends_error_message_if_upstream_fails() {
  let (mut system, supervisor) = TestSystem::start("ActorRefSinkSpec-error");
  let mut actor_probe = ActorProbe::new(&mut system);
  let sink =
    ActorRefSink::<String>::new(actor_probe.reference(), Message::new("complete"), |_error| Message::new("failure"));
  let mut probe = ActorStreamProbe::<String, ()>::sink(&supervisor, Box::new(sink), &Attributes::none());
  probe.send_error(StreamError::from_message("oh dear"));
  actor_probe.expect_msg("failure");
}
