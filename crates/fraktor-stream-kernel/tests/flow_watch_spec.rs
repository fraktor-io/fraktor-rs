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

//! Port of `stream-tests/.../scaladsl/FlowWatchSpec.scala` (3 cases, #255).

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_stream_probe;
  mod test_system;
  mod test_time;

  pub(super) use actor_stream_probe::ActorStreamProbe;
  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext, PoisonPill, Props},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::WatchStage, attributes::Attributes, error::WatchedActorTerminatedError,
};
use support::{ActorStreamProbe, TestSystem, TestTime};

#[derive(Clone, Debug, PartialEq, Eq)]
struct Reply(i32);

struct Replier;

impl Actor for Replier {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&n) = message.downcast_ref::<i32>() {
      context.sender().tell(Reply(n), context.self_ref().clone());
    }
    Ok(())
  }
}

#[test]
fn pass_through_elements_while_actor_is_alive() {
  let (mut system, supervisor) = TestSystem::start("FlowWatchSpec-pass");
  let reply_on_ints = system.actor_of_named(Props::new(|| Replier), "replyOnInts").expect("replyOnInts");
  let mut probe = ActorStreamProbe::<i32, i32>::flow(
    &supervisor,
    Box::new(WatchStage::<i32>::new(reply_on_ints)),
    &Attributes::none(),
  );
  probe.request(2);
  probe.expect_request().send_next(1);
  probe.expect_next(1);
  probe.expect_request().send_next(2);
  probe.expect_next(2);
  probe.expect_no_message(TestTime::dilated(Duration::from_millis(200)));
  probe.request(2);
  probe.expect_request().send_next(3).send_complete();
  probe.expect_next(3);
  probe.expect_complete();
}

#[test]
fn signal_failure_when_target_actor_is_terminated() {
  let (mut system, supervisor) = TestSystem::start("FlowWatchSpec-terminated");
  let target = system.actor_of_named(Props::new(|| Replier), "wanna-fail").expect("wanna-fail");
  let mut probe = ActorStreamProbe::<i32, i32>::flow(
    &supervisor,
    Box::new(WatchStage::<i32>::new(target.clone())),
    &Attributes::none(),
  );
  target.tell(PoisonPill, target.no_sender());
  let error = probe.expect_error();
  let watched = error.downcast_ref::<WatchedActorTerminatedError>().expect("WatchedActorTerminatedError");
  assert_eq!(watched.watching_stage_name(), "Watch");
  assert_eq!(watched.target(), &target);
  assert!(
    error.to_string().starts_with(
      "Actor watched by [Watch] has terminated! Was: Actor[pekko://FlowWatchSpec-terminated/user/wanna-fail#"
    ),
    "unexpected message: {error}"
  );
}

#[test]
fn should_handle_cancel_properly() {
  let (mut system, supervisor) = TestSystem::start("FlowWatchSpec-cancel");
  let dont_reply = system.actor_of_named(Props::empty(), "dontReply").expect("dontReply");
  let mut probe =
    ActorStreamProbe::<i32, i32>::flow(&supervisor, Box::new(WatchStage::<i32>::new(dont_reply)), &Attributes::none());
  probe.request(1);
  probe.expect_request();
  probe.cancel();
  probe.expect_cancellation();
}
