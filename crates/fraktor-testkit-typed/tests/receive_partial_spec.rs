// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko's `ReceivePartialSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ReceivePartialSpec.scala`).
//!
//! A Scala partial function is a function that returns
//! [`PartialReceive::Unhandled`] where the original's is not defined.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit};

#[derive(Clone, Debug, PartialEq)]
enum Command {
  Command1,
  Command2,
}

/// A message that is not `Clone`, so only the actor's own copy can reach
/// the event stream.
#[derive(Debug, PartialEq)]
enum Request {
  Handle,
  Decline(usize),
}

fn handle_only(request: Request) -> PartialReceive<Request> {
  match request {
    | Request::Handle => PartialReceive::Handled(Behaviors::same()),
    | declined => PartialReceive::Unhandled(declined),
  }
}

fn declining_behaviors() -> [(&'static str, Behavior<Request>); 5] {
  [
    ("empty", Behaviors::empty()),
    ("receive_partial", Behaviors::receive_partial(|_, request| handle_only(request))),
    ("try_receive_partial", Behaviors::try_receive_partial(|_, request| Ok(handle_only(request)))),
    ("receive_message_partial", Behaviors::receive_message_partial(handle_only)),
    ("try_receive_message_partial", Behaviors::try_receive_message_partial(|request| Ok(handle_only(request)))),
  ]
}

#[test]
fn an_unhandled_message_event_must_carry_the_message_each_declining_behavior_leaves() {
  let kit = ActorTestKit::new("ReceivePartialSpec");
  let unhandled = kit.create_unhandled_message_probe();
  let carried: Vec<_> = declining_behaviors()
    .into_iter()
    .enumerate()
    .map(|(index, (name, behavior))| {
      kit.spawn(behavior).tell(Request::Decline(index));
      let event = unhandled.receive_message();
      (name, event.with_message::<Request, _>(|request| *request == Request::Decline(index)))
    })
    .collect();

  assert!(
    carried.iter().all(|(_, carried)| *carried == Some(true)),
    "each behavior publishes the very message it left unhandled: {carried:?}"
  );

  for (_, behavior) in declining_behaviors().into_iter().filter(|(name, _)| *name != "empty") {
    kit.spawn(behavior).tell(Request::Handle);
  }
  unhandled.expect_no_message();
}

#[test]
fn a_behavior_test_kit_must_see_the_unhandled_behavior_for_a_message_given_back() {
  for (name, behavior) in declining_behaviors() {
    let mut testkit = BehaviorTestKit::new(behavior);

    testkit.run(Request::Decline(0));

    assert!(testkit.returned_behavior().is_unhandled(), "{name} returns unhandled");
  }
}

#[test]
fn an_immutable_partial_must_correctly_install_the_receive_message_handler() {
  let kit = ActorTestKit::new("ReceivePartialSpec");
  let probe = kit.create_test_probe_named::<Command>("probe");
  let reply = probe.actor_ref().clone();
  let behavior = Behaviors::receive_message_partial(move |command: Command| match command {
    | Command::Command2 => {
      reply.tell(Command::Command2);
      PartialReceive::Handled(Behaviors::same())
    },
    | other => PartialReceive::Unhandled(other),
  });
  let actor = kit.spawn(behavior);

  actor.tell(Command::Command1);
  probe.expect_no_message();

  actor.tell(Command::Command2);
  probe.expect_message(Command::Command2);
}

#[test]
fn an_immutable_partial_must_correctly_install_the_receive_handler() {
  let kit = ActorTestKit::new("ReceivePartialSpec");
  let probe = kit.create_test_probe_named::<Command>("probe");
  let reply = probe.actor_ref().clone();
  let behavior = Behaviors::receive_partial(move |_, command: Command| match command {
    | Command::Command2 => {
      reply.tell(Command::Command2);
      PartialReceive::Handled(Behaviors::same())
    },
    | other => PartialReceive::Unhandled(other),
  });
  let actor = kit.spawn(behavior);

  actor.tell(Command::Command1);
  probe.expect_no_message();

  actor.tell(Command::Command2);
  probe.expect_message(Command::Command2);
}

struct PassThroughInterceptor;

impl BehaviorInterceptor<Request> for PassThroughInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Request>,
    message: Request,
    target: &ReceiveTarget<'_, Request>,
  ) -> Result<PartialReceive<Request>, ActorError> {
    target.apply(ctx, message)
  }
}

#[test]
fn an_unhandled_message_event_must_carry_the_message_an_intercepted_declining_behavior_leaves() {
  type Wrap = fn(Behavior<Request>) -> Behavior<Request>;

  let kit = ActorTestKit::new("ReceivePartialSpecIntercepted");
  let unhandled = kit.create_unhandled_message_probe();

  let wrappers: [(&str, Wrap); 5] = [
    ("pass through", |behavior| Behaviors::intercept(|| PassThroughInterceptor, behavior)),
    ("restart", |behavior| Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::restart())),
    ("stacked", |behavior| {
      Behaviors::intercept(
        || PassThroughInterceptor,
        Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::restart()),
      )
    }),
    ("resume", |behavior| Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::resume())),
    ("stop", |behavior| Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::stop())),
  ];
  let mut id = 0;
  for (label, wrap) in wrappers {
    for (name, behavior) in declining_behaviors() {
      let actor = kit.spawn(wrap(behavior));
      if name != "empty" {
        actor.tell(Request::Handle);
      }
      id += 1;
      actor.tell(Request::Decline(id));
      let event = unhandled.receive_message();
      assert_eq!(
        event.with_message::<Request, _>(|request| *request == Request::Decline(id)),
        Some(true),
        "{label} / {name}"
      );
    }
  }
  let rewritten = Behaviors::empty::<Request>().transform_messages(|_: Request| Some(Request::Decline(77)));
  kit.spawn(rewritten).tell(Request::Decline(76));
  let event = unhandled.receive_message();
  assert_eq!(event.with_message::<Request, _>(|request| *request == Request::Decline(77)), Some(true));
  unhandled.expect_no_message();
}

#[test]
fn interception_must_not_reconstruct_consumed_or_converted_messages() {
  let kit = ActorTestKit::new("ConsumedOrConverted");
  let unhandled = kit.create_unhandled_message_probe();

  for (case, request) in
    [("handle", Request::Handle), ("decline-0", Request::Decline(0)), ("decline-17", Request::Decline(17))]
  {
    let consumed = Behaviors::receive_message(|_: Request| Behaviors::unhandled());
    kit.spawn(Behaviors::intercept(|| PassThroughInterceptor, consumed)).tell(request);
    let event = unhandled.receive_message();
    assert_eq!(event.with_message::<Request, _>(|_| ()), None, "consumed {case} must stay empty");
  }

  for (request, mapped) in
    [(Request::Handle, 0_usize), (Request::Decline(17), 42_usize), (Request::Decline(99), 100_usize)]
  {
    let converted = Behaviors::empty::<usize>().transform_messages(move |_: Request| Some(mapped));
    kit.spawn(converted).tell(request);
    let event = unhandled.receive_message();
    assert_eq!(event.with_message::<Request, _>(|_| ()), None, "converted {mapped} must not carry Request");
    assert_eq!(event.with_message::<usize, _>(|_| ()), None, "converted {mapped} must not carry usize");
  }

  unhandled.expect_no_message();
}
