// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0,
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextDelegateSpec.scala.

use std::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, FishingOutcome};

#[derive(Clone, Debug, PartialEq, Eq)]
enum PingPongCommand {
  Ping,
  Pong,
  UnPingable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BehaviorTag {
  PingTag,
  PongTag,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
  ResponseFrom(BehaviorTag, PingPongCommand),
  ForwardTo(BehaviorTag),
}

fn ping(monitor: ActorRef<Event>) -> Behavior<PingPongCommand> {
  Behaviors::receive_partial(move |ctx: &mut dyn ActorContext<PingPongCommand>, msg| match msg {
    | PingPongCommand::Ping => {
      monitor.tell(Event::ResponseFrom(BehaviorTag::PingTag, PingPongCommand::Ping));
      PartialReceive::Handled(Behaviors::same())
    },
    | PingPongCommand::Pong => {
      monitor.tell(Event::ForwardTo(BehaviorTag::PongTag));
      PartialReceive::Handled(ctx.delegate(pong(monitor.clone()), PingPongCommand::Pong))
    },
    | unpingable @ PingPongCommand::UnPingable => PartialReceive::Unhandled(unpingable),
  })
}

fn pong(monitor: ActorRef<Event>) -> Behavior<PingPongCommand> {
  Behaviors::receive(move |ctx: &mut dyn ActorContext<PingPongCommand>, msg| match msg {
    | PingPongCommand::Ping => {
      monitor.tell(Event::ForwardTo(BehaviorTag::PingTag));
      ctx.delegate(ping(monitor.clone()), PingPongCommand::Ping)
    },
    | PingPongCommand::Pong => {
      monitor.tell(Event::ResponseFrom(BehaviorTag::PongTag, PingPongCommand::Pong));
      Behaviors::same()
    },
    | PingPongCommand::UnPingable => {
      monitor.tell(Event::ForwardTo(BehaviorTag::PingTag));
      ctx.delegate(ping(monitor.clone()), PingPongCommand::UnPingable)
    },
  })
}

// ActorContextDelegateSpec: "delegate message by given behavior and handle resulting Behavior.same properly"
#[test]
fn delegate_message_by_given_behavior_and_handle_resulting_behavior_same_properly() {
  let kit = ActorTestKit::new("ActorContextDelegateSpec-same");
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let behavior = Behaviors::setup(move |_ctx| ping(monitor.clone()));
  let actor = kit.spawn(behavior);

  actor.tell(PingPongCommand::Pong);
  probe.expect_message(Event::ForwardTo(BehaviorTag::PongTag));
  probe.expect_message(Event::ResponseFrom(BehaviorTag::PongTag, PingPongCommand::Pong));

  actor.tell(PingPongCommand::Pong);
  probe.expect_message(Event::ResponseFrom(BehaviorTag::PongTag, PingPongCommand::Pong));

  actor.tell(PingPongCommand::Ping);
  probe.expect_message(Event::ForwardTo(BehaviorTag::PingTag));
  probe.expect_message(Event::ResponseFrom(BehaviorTag::PingTag, PingPongCommand::Ping));
}

// ActorContextDelegateSpec: "publish unhandled message to eventStream as UnhandledMessage and switch to delegator behavior"
#[test]
fn publish_unhandled_message_to_event_stream_and_switch_to_delegator_behavior() {
  let kit = ActorTestKit::new("ActorContextDelegateSpec-unhandled");
  let dead_letters = kit.create_unhandled_message_probe();
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let behavior = Behaviors::setup(move |_ctx| pong(monitor.clone()));
  let actor = kit.spawn(behavior);

  actor.tell(PingPongCommand::UnPingable);
  probe.expect_message(Event::ForwardTo(BehaviorTag::PingTag));

  dead_letters.fish_for_message(dead_letters.remaining_or_default(), "unhandled UnPingable", |unhandled| {
    if unhandled.with_message::<PingPongCommand, _>(|cmd| *cmd == PingPongCommand::UnPingable).unwrap_or(false) {
      FishingOutcome::Complete
    } else {
      FishingOutcome::Fail(String::from("unexpected message"))
    }
  });

  actor.tell(PingPongCommand::Ping);
  probe.expect_message(Event::ResponseFrom(BehaviorTag::PingTag, PingPongCommand::Ping));
}

#[derive(Debug)]
struct DelegatedFailure;

impl fmt::Display for DelegatedFailure {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("delegated failure")
  }
}

impl Error for DelegatedFailure {}

#[derive(Clone, Debug, PartialEq, Eq)]
enum FailingCommand {
  FailWhileInterpreting,
  FailWhileStarting,
  Probe,
}

fn failing_while_interpreting() -> Behavior<FailingCommand> {
  Behaviors::try_receive(|_ctx, _msg| Err(ActorError::from(DelegatedFailure)))
}

fn failing_while_starting() -> Behavior<FailingCommand> {
  Behaviors::try_setup(|_ctx| Err(ActorError::from(DelegatedFailure)))
}

fn fail_twice_then_probe_under_resume(kit: &ActorTestKit, caller: Behavior<FailingCommand>) {
  let actor = kit.spawn(Behaviors::supervise(caller).on_failure::<DelegatedFailure>(SupervisorStrategy::resume()));
  actor.tell(FailingCommand::FailWhileInterpreting);
  actor.tell(FailingCommand::FailWhileStarting);
  actor.tell(FailingCommand::Probe);
}

#[test]
fn delegate_preserves_the_typed_failure_of_the_delegator_for_the_outer_supervisor() {
  let kit = ActorTestKit::new("ActorContextDelegateSpec-typed-failure");
  let probe = kit.create_test_probe::<&'static str>();
  let monitor = probe.actor_ref().clone();
  let caller = Behaviors::receive(move |ctx: &mut dyn ActorContext<FailingCommand>, msg| match msg {
    | FailingCommand::FailWhileInterpreting => ctx.delegate(failing_while_interpreting(), msg),
    | FailingCommand::FailWhileStarting => ctx.delegate(failing_while_starting(), msg),
    | FailingCommand::Probe => {
      monitor.tell("resumed");
      Behaviors::same()
    },
  });

  fail_twice_then_probe_under_resume(&kit, caller);

  probe.expect_message("resumed");
}

#[test]
fn try_delegate_returns_the_typed_failure_of_the_delegator_to_the_caller() {
  let kit = ActorTestKit::new("ActorContextDelegateSpec-try-delegate");
  let probe = kit.create_test_probe::<&'static str>();
  let monitor = probe.actor_ref().clone();
  let caller = Behaviors::try_receive(move |ctx: &mut dyn ActorContext<FailingCommand>, msg| match msg {
    | FailingCommand::FailWhileInterpreting => {
      let failure = ctx.try_delegate(failing_while_interpreting(), msg).expect_err("interpreting fails");
      assert!(failure.is::<DelegatedFailure>());
      Err(failure)
    },
    | FailingCommand::FailWhileStarting => {
      let failure = ctx.try_delegate(failing_while_starting(), msg).expect_err("starting fails");
      assert!(failure.is::<DelegatedFailure>());
      Err(failure)
    },
    | FailingCommand::Probe => {
      monitor.tell("resumed");
      Ok(Behaviors::same())
    },
  });

  fail_twice_then_probe_under_resume(&kit, caller);

  probe.expect_message("resumed");
}
