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

//! Port of `stream-tests/.../scaladsl/ActorRefBackpressureSourceSpec.scala` (#1898).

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
  pub(super) use test_time::TestTime;
}

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, Status},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{
    ActorInteropError, ActorRefBackpressureSource, CompletionMatcher, CompletionStrategy, FailureMatcher,
  },
  attributes::Attributes,
  error::StreamError,
  stage_actor::StreamSupervisor,
};
use support::{ActorProbe, ActorStreamProbe, TestSystem, TestTime};

#[derive(Clone, Debug, PartialEq)]
struct AckMsg;

fn ok_drains() -> CompletionMatcher {
  CompletionMatcher::new(|message: &Message| (message == "ok").then_some(CompletionStrategy::Draining))
}

fn materialize(
  supervisor: &StreamSupervisor,
  completion: CompletionMatcher,
  failure: FailureMatcher,
) -> (ActorRef, ActorStreamProbe<(), i32>) {
  materialize_acking(supervisor, None, completion, failure)
}

fn materialize_acking(
  supervisor: &StreamSupervisor,
  ack_to: Option<ActorRef>,
  completion: CompletionMatcher,
  failure: FailureMatcher,
) -> (ActorRef, ActorStreamProbe<(), i32>) {
  let source = ActorRefBackpressureSource::<i32>::new(ack_to, Message::new(AckMsg), completion, failure);
  let mut reference = None;
  let probe = ActorStreamProbe::source(supervisor, |out| {
    let (logic, actor) = source.create_logic(out, &Attributes::none(), supervisor).expect("stage actor");
    reference = Some(actor);
    logic
  });
  (reference.expect("materialized ActorRef"), probe)
}

#[test]
fn emit_received_messages_to_the_stream_and_ack() {
  let (mut system, supervisor) = TestSystem::start("ActorRefBackpressureSourceSpec-emit");
  let mut probe = ActorProbe::new(&mut system);
  let (actor, mut s) = materialize(&supervisor, ok_drains(), FailureMatcher::empty());
  s.request(10);
  actor.tell(1_i32, probe.reference());
  s.expect_next(1);
  probe.expect_msg(AckMsg);
  assert!(probe.last_had_no_sender(), "the stage shows itself as the sender");
  actor.tell(2_i32, probe.reference());
  s.expect_next(2);
  probe.expect_msg(AckMsg);
  assert!(probe.last_had_no_sender(), "the stage shows itself as the sender");
  s.expect_no_message(TestTime::dilated(Duration::from_millis(50)));
  actor.tell("ok", actor.no_sender());
  s.expect_complete();
}

// ActorRefBackpressureSource.scala:77-79,91 — `s ! ackMessage` has no implicit sender, also for a given `ackTo`.
#[test]
fn ack_a_given_target_from_no_sender() {
  let (mut system, supervisor) = TestSystem::start("ActorRefBackpressureSourceSpec-ack-to");
  let (mut target, mut producer) = (ActorProbe::new(&mut system), ActorProbe::new(&mut system));
  let (actor, mut s) = materialize_acking(&supervisor, Some(target.reference()), ok_drains(), FailureMatcher::empty());
  s.request(10);
  for element in [1_i32, 2] {
    actor.tell(element, producer.reference());
    s.expect_next(element);
    target.expect_msg(AckMsg);
    assert!(target.last_had_no_sender(), "the stage shows itself as the sender");
  }
  producer.expect_no_message(Duration::ZERO);
}

#[test]
fn fail_when_consumer_does_not_await_ack() {
  let (mut system, supervisor) = TestSystem::start("ActorRefBackpressureSourceSpec-overrun");
  let probe = ActorProbe::new(&mut system);
  let (actor, mut s) = materialize(&supervisor, CompletionMatcher::empty(), FailureMatcher::empty());
  for n in 1..=20 {
    actor.tell(n, probe.reference());
  }
  s.request(1);
  let mut n = 1;
  loop {
    if n > 10 {
      s.expect_complete();
      return;
    }
    match s.expect_next_or_error() {
      | Ok(element) => assert_eq!(element, n),
      | Err(error) => {
        assert_eq!(error.downcast_ref(), Some(&ActorInteropError::ElementBeforeAck));
        return;
      },
    }
    n += 1;
  }
}

#[test]
fn complete_after_receiving_status_success() {
  let (mut system, supervisor) = TestSystem::start("ActorRefBackpressureSourceSpec-complete");
  let mut probe = ActorProbe::new(&mut system);
  let (actor, mut s) = materialize(&supervisor, ok_drains(), FailureMatcher::empty());
  s.request(10);
  actor.tell(1_i32, probe.reference());
  s.expect_next(1);
  probe.expect_msg(AckMsg);
  actor.tell("ok", actor.no_sender());
  s.expect_complete();
}

#[test]
fn fail_after_receiving_status_failure() {
  let (mut system, supervisor) = TestSystem::start("ActorRefBackpressureSourceSpec-failure");
  let mut probe = ActorProbe::new(&mut system);
  let failure = FailureMatcher::new(|message: &Message| {
    message.downcast_ref::<Status>().and_then(Status::cause).map(|cause| StreamError::from_message(cause.to_string()))
  });
  let (actor, mut s) = materialize(&supervisor, CompletionMatcher::empty(), failure);
  s.request(10);
  actor.tell(1_i32, probe.reference());
  s.expect_next(1);
  probe.expect_msg(AckMsg);
  actor.tell(Status::failure(StreamError::from_message("test")), actor.no_sender());
  assert_eq!(s.expect_error().to_string(), "test");
}

#[test]
fn not_buffer_elements_after_receiving_status_success() {
  let (mut system, supervisor) = TestSystem::start("ActorRefBackpressureSourceSpec-no-buffer");
  let mut probe = ActorProbe::new(&mut system);
  let (actor, mut s) = materialize(&supervisor, ok_drains(), FailureMatcher::empty());
  s.request(10);
  actor.tell(1_i32, probe.reference());
  s.expect_next(1);
  probe.expect_msg(AckMsg);
  assert!(probe.last_had_no_sender(), "the stage shows itself as the sender");
  actor.tell(2_i32, probe.reference());
  s.expect_next(2);
  probe.expect_msg(AckMsg);
  assert!(probe.last_had_no_sender(), "the stage shows itself as the sender");
  actor.tell("ok", actor.no_sender());
  for _ in 0..4 {
    actor.tell(100_i32, probe.reference());
  }
  s.pump();
  probe.expect_no_message(TestTime::dilated(Duration::from_millis(200)));
  s.expect_complete();
}

#[test]
fn a_matching_failure_skips_the_completion_matcher() {
  let (_system, supervisor) = TestSystem::start("ActorRefBackpressureSourceSpec-failure-before-completion");
  let (actor, mut probe) = materialize(
    &supervisor,
    CompletionMatcher::new(|_| panic!("completion matcher ran after a failure match")),
    FailureMatcher::new(|_| Some(StreamError::from_message("matched failure"))),
  );
  actor.tell("failure", actor.no_sender());
  assert_eq!(probe.expect_error().to_string(), "matched failure");
}
