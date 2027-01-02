// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowAskSpec.scala` (11 cases, #255).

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

mod flow_ask {
  use super::{
    default_timeout, Actor, ActorContext, ActorError, ActorStreamProbe, AskStage, Attributes, Message, Props,
    TestSystem,
  };

  mod user_value_drops;
}

use std::{error::Error, fmt, thread, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, PoisonPill, Props, Status},
  message::Message,
  routing::AskTimeoutError,
  timing::timeout::Timeout,
};
use fraktor_stream_domain::supervision::SupervisionDirective;
use fraktor_stream_kernel::kernel::{
  actor_interop::AskStage,
  attributes::{Attributes, SupervisionStrategyAttribute},
  error::WatchedActorTerminatedError,
  io::IllegalArgumentError,
  supervision::SupervisionDecider,
};
use support::{ActorProbe, ActorStreamProbe, TestSystem, TestTime};

#[derive(Clone, Debug, PartialEq, Eq)]
struct Reply(i32);

#[derive(Clone, Debug)]
struct BoomError(String);

impl fmt::Display for BoomError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl Error for BoomError {}

#[derive(Clone, Debug)]
struct InnerCause(String);

impl fmt::Display for InnerCause {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl Error for InnerCause {}

#[derive(Clone, Debug)]
struct ChainedBoomError {
  message: String,
  source: InnerCause,
}

impl fmt::Display for ChainedBoomError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl Error for ChainedBoomError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    Some(&self.source)
  }
}

struct FailWithChainedError;

impl Actor for FailWithChainedError {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&n) = message.downcast_ref::<i32>() {
      let self_ref = context.self_ref();
      let error = ChainedBoomError { message: format!("Outer boom for {n}!"), source: InnerCause(format!("root {n}")) };
      context.sender().tell(Status::failure(error), self_ref);
    }
    Ok(())
  }
}

struct Replier;

impl Actor for Replier {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&n) = message.downcast_ref::<i32>() {
      context.sender().tell(Reply(n), context.self_ref());
    }
    Ok(())
  }
}

struct RandomDelaysReplier;

impl Actor for RandomDelaysReplier {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&n) = message.downcast_ref::<i32>() {
      let reply_to = context.sender();
      let self_ref = context.self_ref();
      let delay_ms = ((n * 7) % 9 + 1) as u64;
      thread::spawn(move || {
        thread::sleep(TestTime::dilated(Duration::from_millis(delay_ms)));
        reply_to.tell(Reply(n), self_ref);
      });
    }
    Ok(())
  }
}

struct StatusReplier;

impl Actor for StatusReplier {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&n) = message.downcast_ref::<i32>() {
      context.sender().tell(Status::success(Reply(n)), context.self_ref());
    }
    Ok(())
  }
}

struct FailOn(i32);

impl Actor for FailOn {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&n) = message.downcast_ref::<i32>() {
      let self_ref = context.self_ref();
      if n == self.0 {
        context.sender().tell(Status::failure(BoomError(format!("Booming for {n}!"))), self_ref);
      } else {
        context.sender().tell(Status::success(Reply(n)), self_ref);
      }
    }
    Ok(())
  }
}

struct FailOnAllExcept(i32);

impl Actor for FailOnAllExcept {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&n) = message.downcast_ref::<i32>() {
      let self_ref = context.self_ref();
      if n == self.0 {
        context.sender().tell(Status::success(Reply(n)), self_ref);
      } else {
        context.sender().tell(Status::failure(BoomError(format!("Booming for {}!", self.0))), self_ref);
      }
    }
    Ok(())
  }
}

fn default_timeout() -> Timeout {
  Timeout::new(TestTime::dilated(Duration::from_secs(10)))
}

fn feed_and_complete<S: Send + 'static, T: fmt::Debug + PartialEq + Send + 'static>(
  probe: &mut ActorStreamProbe<S, T>,
  items: impl IntoIterator<Item = S>,
) {
  for item in items {
    probe.expect_request().send_next(item);
  }
  probe.send_complete();
}

#[test]
fn produce_asked_elements() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-produce");
  let reply_on_ints = system.actor_of_named(Props::new(|| Replier), "replyOnInts").expect("replyOnInts");
  let mut probe = ActorStreamProbe::<i32, Reply>::flow(
    &supervisor,
    Box::new(AskStage::<i32, Reply>::new(4, reply_on_ints, default_timeout()).unwrap()),
    &Attributes::none(),
  );
  feed_and_complete(&mut probe, 1..=3);
  probe.request(2);
  probe.expect_next(Reply(1));
  probe.expect_next(Reply(2));
  probe.expect_no_message(TestTime::dilated(Duration::from_millis(100)));
  probe.request(2);
  probe.expect_next(Reply(3));
  probe.expect_complete();
}

#[test]
fn produce_asked_elements_simple_ask() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-simple");
  let reply_on_ints = system.actor_of_named(Props::new(|| Replier), "replyOnInts").expect("replyOnInts");
  let mut probe = ActorStreamProbe::<i32, Reply>::flow(
    &supervisor,
    Box::new(AskStage::<i32, Reply>::simple(reply_on_ints, default_timeout())),
    &Attributes::none(),
  );
  probe.request(2);
  probe.expect_request().send_next(1);
  probe.expect_request().send_next(2);
  probe.expect_next(Reply(1));
  probe.expect_next(Reply(2));
  probe.expect_no_message(TestTime::dilated(Duration::from_millis(100)));
  probe.request(2);
  probe.expect_request().send_next(3).send_complete();
  probe.expect_next(Reply(3));
  probe.expect_complete();
}

#[test]
fn produce_asked_elements_when_replies_are_status_success() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-status-success");
  let status_replier = system.actor_of_named(Props::new(|| StatusReplier), "statusReplier").expect("statusReplier");
  let mut probe = ActorStreamProbe::<i32, Reply>::flow(
    &supervisor,
    Box::new(AskStage::<i32, Reply>::new(4, status_replier, default_timeout()).unwrap()),
    &Attributes::none(),
  );
  feed_and_complete(&mut probe, 1..=3);
  probe.request(2);
  probe.expect_next(Reply(1));
  probe.expect_next(Reply(2));
  probe.expect_no_message(TestTime::dilated(Duration::from_millis(100)));
  probe.request(2);
  probe.expect_next(Reply(3));
  probe.expect_complete();
}

#[test]
fn produce_future_elements_in_order() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-in-order");
  let reply_random_delays =
    system.actor_of_named(Props::new(|| RandomDelaysReplier), "replyRandomDelays").expect("replyRandomDelays");
  let mut probe = ActorStreamProbe::<i32, Reply>::flow(
    &supervisor,
    Box::new(AskStage::<i32, Reply>::new(4, reply_random_delays, default_timeout()).unwrap()),
    &Attributes::none(),
  );
  probe.request(1000);
  let mut next_input = 1;
  let mut expected_output = 1;
  while expected_output <= 50 {
    while next_input <= 50 && probe.try_request() {
      probe.send_next(next_input);
      next_input += 1;
      if next_input > 50 {
        probe.send_complete();
      }
    }
    probe.expect_next(Reply(expected_output));
    expected_output += 1;
  }
  probe.expect_complete();
}

#[test]
fn signal_ask_timeout_failure() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-timeout");
  let dont_reply = system.actor_of_named(Props::empty(), "dontReply").expect("dontReply");
  let short_timeout = Timeout::new(TestTime::dilated(Duration::from_millis(10)));
  let mut probe = ActorStreamProbe::<String, Reply>::flow(
    &supervisor,
    Box::new(AskStage::<String, Reply>::new(4, dont_reply, short_timeout).unwrap()),
    &Attributes::none(),
  );
  probe.request(10);
  probe.expect_request().send_next(String::from("1 + nope"));
  let error = probe.expect_error();
  assert!(error.downcast_ref::<AskTimeoutError>().is_some(), "expected AskTimeoutError, got {error}");
  assert!(
    error.to_string().starts_with("Ask timed out on [Actor[fraktor://FlowAskSpec-timeout/user/dontReply#"),
    "unexpected message: {error}"
  );
}

#[test]
fn signal_ask_failure() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-failure");
  let fails_on_1 = system.actor_of_named(Props::new(|| FailOn(1)), "failureReplier-1").expect("failureReplier-1");
  let mut probe = ActorStreamProbe::<i32, Reply>::flow(
    &supervisor,
    Box::new(AskStage::<i32, Reply>::new(4, fails_on_1, default_timeout()).unwrap()),
    &Attributes::none(),
  );
  probe.request(10);
  probe.expect_request().send_next(1);
  let error = probe.expect_error();
  assert_eq!(error.to_string(), "Booming for 1!");
}

#[test]
fn signal_failure_when_target_actor_is_terminated() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-terminated");
  let target = system.actor_of_named(Props::new(|| Replier), "wanna-fail").expect("wanna-fail");
  let mut probe = ActorStreamProbe::<i32, Reply>::flow(
    &supervisor,
    Box::new(AskStage::<i32, Reply>::new(4, target.clone(), default_timeout()).unwrap()),
    &Attributes::none(),
  );
  target.tell(PoisonPill, target.no_sender());
  let error = probe.expect_error();
  let watched = error.downcast_ref::<WatchedActorTerminatedError>().expect("WatchedActorTerminatedError");
  assert_eq!(watched.watching_stage_name(), "ask()");
  assert_eq!(watched.target(), &target);
  assert!(
    error.to_string().starts_with(
      "Actor watched by [ask()] has terminated! Was: Actor[fraktor://FlowAskSpec-terminated/user/wanna-fail#"
    ),
    "unexpected message: {error}"
  );
}

#[test]
fn a_failure_mid_stream_must_skip_element_with_resume_strategy() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-mid-stream");
  let mut actor_probe = ActorProbe::new(&mut system);
  let attrs = Attributes::from_attribute(SupervisionStrategyAttribute::new(SupervisionDecider::resuming()));
  let mut stream = ActorStreamProbe::<String, String>::flow(
    &supervisor,
    Box::new(AskStage::<String, String>::new(5, actor_probe.reference(), default_timeout()).unwrap()),
    &attrs,
  );
  stream.request(10);
  let mut pending = ["a", "b", "c", "d", "e", "f"].into_iter();
  let mut feed = |stream: &mut ActorStreamProbe<String, String>| {
    while stream.try_request() {
      if let Some(next) = pending.next() {
        stream.send_next(String::from(next));
      } else {
        stream.send_complete();
        break;
      }
    }
  };
  feed(&mut stream);
  actor_probe.expect_msg(String::from("a"));
  actor_probe.last_sender().tell(String::from("a"), actor_probe.reference());
  feed(&mut stream);
  actor_probe.expect_msg(String::from("b"));
  actor_probe.last_sender().tell(String::from("b"), actor_probe.reference());
  feed(&mut stream);
  actor_probe.expect_msg(String::from("c"));
  let c_sender = actor_probe.last_sender();
  feed(&mut stream);
  actor_probe.expect_msg(String::from("d"));
  actor_probe.last_sender().tell(String::from("d"), actor_probe.reference());
  feed(&mut stream);
  actor_probe.expect_msg(String::from("e"));
  actor_probe.last_sender().tell(String::from("e"), actor_probe.reference());
  feed(&mut stream);
  actor_probe.expect_msg(String::from("f"));
  actor_probe.last_sender().tell(String::from("f"), actor_probe.reference());
  feed(&mut stream);
  c_sender.tell(Status::failure(BoomError(String::from("Booom!"))), actor_probe.reference());
  for expected in ["a", "b", "d", "e", "f"] {
    stream.expect_next(String::from(expected));
  }
  stream.expect_complete();
}

#[test]
fn resume_after_ask_failure() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-resume");
  let fails_on_3 = system.actor_of_named(Props::new(|| FailOn(3)), "failureReplier-3").expect("failureReplier-3");
  let attrs = Attributes::from_attribute(SupervisionStrategyAttribute::new(SupervisionDecider::resuming()));
  let mut probe = ActorStreamProbe::<i32, Reply>::flow(
    &supervisor,
    Box::new(AskStage::<i32, Reply>::new(4, fails_on_3, default_timeout()).unwrap()),
    &attrs,
  );
  probe.request(10);
  for n in 1..=5 {
    probe.expect_request().send_next(n);
  }
  probe.send_complete();
  for n in [1, 2, 4, 5] {
    probe.expect_next(Reply(n));
  }
  probe.expect_complete();
}

#[test]
fn resume_after_multiple_failures() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-resume-multi");
  let fail_all_except_6 =
    system.actor_of_named(Props::new(|| FailOnAllExcept(6)), "failureReplier-6").expect("failureReplier-6");
  let attrs = Attributes::from_attribute(SupervisionStrategyAttribute::new(SupervisionDecider::resuming()));
  let mut probe = ActorStreamProbe::<i32, Reply>::flow(
    &supervisor,
    Box::new(AskStage::<i32, Reply>::new(2, fail_all_except_6, default_timeout()).unwrap()),
    &attrs,
  );
  probe.request(1);
  for n in 1..=6 {
    probe.expect_request().send_next(n);
  }
  probe.send_complete();
  probe.expect_next(Reply(6));
  probe.expect_complete();
}

#[test]
fn should_handle_cancel_properly() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-cancel");
  let dont_reply = system.actor_of_named(Props::empty(), "dontReply").expect("dontReply");
  let mut probe = ActorStreamProbe::<i32, Reply>::flow(
    &supervisor,
    Box::new(AskStage::<i32, Reply>::new(4, dont_reply, default_timeout()).unwrap()),
    &Attributes::none(),
  );
  probe.expect_request();
  probe.cancel();
  probe.expect_cancellation();
}

#[test]
fn preserve_failure_cause_and_source_chain() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-failure-cause");
  let failing =
    system.actor_of_named(Props::new(|| FailWithChainedError), "chainedFailureReplier").expect("chainedFailureReplier");
  let mut probe = ActorStreamProbe::<i32, Reply>::flow(
    &supervisor,
    Box::new(AskStage::<i32, Reply>::new(4, failing, default_timeout()).unwrap()),
    &Attributes::none(),
  );
  probe.request(10);
  probe.expect_request().send_next(1);
  let error = probe.expect_error();
  let outer = error.downcast_ref::<ChainedBoomError>().expect("expected ChainedBoomError via downcast_ref");
  assert_eq!(outer.message, "Outer boom for 1!");
  let inner = error
    .source()
    .and_then(|source| source.downcast_ref::<InnerCause>())
    .expect("expected InnerCause in error source chain");
  assert_eq!(inner.0, "root 1");
  assert_eq!(error.to_string(), "Outer boom for 1!");
}

#[test]
fn typed_supervision_matches_original_ask_failure_type() {
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-typed-supervision");
  let fails_on_2 = system.actor_of_named(Props::new(|| FailOn(2)), "typedFailureReplier").expect("typedFailureReplier");
  let decider = SupervisionDecider::new(|error| {
    if error.downcast_ref::<BoomError>().is_some() {
      SupervisionDirective::Resume
    } else {
      SupervisionDirective::Stop
    }
  });
  let attrs = Attributes::from_attribute(SupervisionStrategyAttribute::new(decider));
  let mut probe = ActorStreamProbe::<i32, Reply>::flow(
    &supervisor,
    Box::new(AskStage::<i32, Reply>::new(4, fails_on_2, default_timeout()).unwrap()),
    &attrs,
  );
  probe.request(10);
  for n in 1..=3 {
    probe.expect_request().send_next(n);
  }
  probe.send_complete();
  probe.expect_next(Reply(1));
  probe.expect_next(Reply(3));
  probe.expect_complete();
}

#[test]
fn reject_parallelism_below_one() {
  for parallelism in [0, -1, i32::MIN] {
    let error = AskStage::<i32, Reply>::new(parallelism, ActorRef::ignore(), default_timeout()).map(drop).unwrap_err();
    let cause = error.downcast_ref::<IllegalArgumentError>().expect("an IllegalArgumentError was expected");
    assert_eq!(cause.to_string(), "requirement failed: parallelism must be at least 1");
  }
}
