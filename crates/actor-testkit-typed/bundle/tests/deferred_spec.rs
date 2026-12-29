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

//! Ported from Pekko's `DeferredSpec` and `DeferredStubbedSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/DeferredSpec.scala`).
//!
//! `DeferredSpec` spawns its actors in the system of an `ActorTestKit` and
//! checks them with `TestProbe`s; `DeferredStubbedSpec` runs the behavior in
//! a `BehaviorTestKit` and checks a `TestInbox`.
//!
//! All nine cases (7 in `DeferredSpec` and 2 in `DeferredStubbedSpec`) are
//! ported here. "must stop when exception from factory" and "must not allow
//! setup(same)" expect the error of the failed creation through
//! `LoggingTestKit` (#1395). The kernel names the cause
//! `ActorInitializationException`, as Pekko wraps the failure, so the port
//! matches the cause by that name.

use std::panic::{self, AssertUnwindSafe};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, TestInbox},
  logging_test_kit::LoggingTestKit,
};

/// The name the kernel gives the failure of an actor's creation.
const ACTOR_INITIALIZATION_EXCEPTION: &str = "ActorInitializationException";

#[derive(Clone, Debug, PartialEq)]
enum Command {
  Ping,
}

#[derive(Clone, Debug, PartialEq)]
enum Event {
  Pong,
  Started,
}

/// `DeferredSpec.target`.
fn target(monitor: ActorRef<Event>) -> Behavior<Command> {
  Behaviors::receive(move |_, command| match command {
    | Command::Ping => {
      monitor.tell(Event::Pong);
      Behaviors::same()
    },
  })
}

#[test]
fn deferred_behavior_must_create_underlying() {
  let kit = ActorTestKit::new("DeferredSpec");
  let probe = kit.create_test_probe_named::<Event>("evt");
  let reply = probe.actor_ref().clone();
  let behavior = Behaviors::setup(move |_: &mut dyn ActorContext<Command>| {
    reply.tell(Event::Started);
    target(reply.clone())
  });
  probe.expect_no_message(); // not yet
  kit.spawn(behavior);
  // It's supposed to be created immediately (not waiting for the first
  // message).
  probe.expect_message(Event::Started);
}

#[test]
fn deferred_behavior_must_stop_when_deferred_result_it_stopped() {
  let kit = ActorTestKit::new("DeferredSpec");
  let probe = kit.create_test_probe_named::<Event>("evt");
  let reply = probe.actor_ref().clone();
  let behavior = Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
    let child: ActorRef<Command> =
      context.spawn_anonymous(Behaviors::setup(|_: &mut dyn ActorContext<Command>| Behaviors::stopped()));
    context.watch(&child);
    let reply = reply.clone();
    Behaviors::receive_with_signal(
      |_, _: Command| Behaviors::same(),
      move |_, signal| match signal {
        | Signal::Terminated(terminated) if terminated.actor_ref() == &child => {
          reply.tell(Event::Pong);
          Behaviors::stopped()
        },
        | _ => Behaviors::unhandled(),
      },
    )
  });
  kit.spawn(behavior);
  probe.expect_message(Event::Pong);
}

#[test]
fn deferred_behavior_must_stop_when_exception_from_factory() {
  let kit = ActorTestKit::new("DeferredSpec");
  let probe = kit.create_test_probe_named::<Event>("evt");
  let reply = probe.actor_ref().clone();
  let behavior = Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
    let started = reply.clone();
    let child: ActorRef<Command> =
      context.spawn_anonymous(Behaviors::setup(move |_: &mut dyn ActorContext<Command>| -> Behavior<Command> {
        started.tell(Event::Started);
        panic!("simulated exc from factory")
      }));
    context.watch(&child);
    let reply = reply.clone();
    Behaviors::receive_with_signal(
      |_, _: Command| Behaviors::same(),
      move |_, signal| match signal {
        | Signal::Terminated(terminated) if terminated.actor_ref() == &child => {
          reply.tell(Event::Pong);
          Behaviors::stopped()
        },
        | Signal::ChildFailed(failed) if failed.actor_ref() == &child => {
          reply.tell(Event::Pong);
          Behaviors::stopped()
        },
        | _ => Behaviors::unhandled(),
      },
    )
  });
  LoggingTestKit::error_cause_named(ACTOR_INITIALIZATION_EXCEPTION).expect(kit.system(), || {
    kit.spawn(behavior);
    probe.expect_message(Event::Started);
    probe.expect_message(Event::Pong);
  });
}

#[test]
fn deferred_behavior_must_create_underlying_when_nested() {
  let kit = ActorTestKit::new("DeferredSpec");
  let probe = kit.create_test_probe_named::<Event>("evt");
  let reply = probe.actor_ref().clone();
  let behavior = Behaviors::setup(move |_: &mut dyn ActorContext<Command>| {
    let reply = reply.clone();
    Behaviors::setup(move |_: &mut dyn ActorContext<Command>| {
      reply.tell(Event::Started);
      target(reply.clone())
    })
  });
  kit.spawn(behavior);
  probe.expect_message(Event::Started);
}

#[test]
fn deferred_stubbed_must_create_underlying_deferred_behavior_immediately() {
  let inbox = TestInbox::<Event>::named("evt");
  let reply = inbox.actor_ref().clone();
  let behavior = Behaviors::setup(move |_: &mut dyn ActorContext<Command>| {
    reply.tell(Event::Started);
    target(reply.clone())
  });
  BehaviorTestKit::new(behavior);
  // It's supposed to be created immediately (not waiting for the first
  // message).
  assert_eq!(inbox.receive_message(), Event::Started);
}

#[test]
fn deferred_stubbed_must_stop_when_exception_from_factory() {
  let inbox = TestInbox::<Event>::named("evt");
  let reply = inbox.actor_ref().clone();
  let behavior = Behaviors::setup(move |_: &mut dyn ActorContext<Command>| -> Behavior<Command> {
    reply.tell(Event::Started);
    panic!("simulated exc from factory");
  });
  let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| BehaviorTestKit::new(behavior))) else {
    panic!("the factory's failure does not reach the caller");
  };
  assert_eq!(payload.downcast_ref::<&str>(), Some(&"simulated exc from factory"));
  assert_eq!(inbox.receive_message(), Event::Started);
}

fn setup_started_target(reply: ActorRef<Event>) -> Behavior<Command> {
  Behaviors::setup(move |_: &mut dyn ActorContext<Command>| {
    reply.tell(Event::Started);
    target(reply.clone())
  })
}

#[test]
fn deferred_behavior_must_un_defer_underlying_when_wrapped_by_transform_messages() {
  let kit = ActorTestKit::new("DeferredSpec");
  let probe = kit.create_test_probe_named::<Event>("evt");
  let behavior = setup_started_target(probe.actor_ref().clone()).transform_messages(|m: Command| Some(m));
  probe.expect_no_message();
  let actor = kit.spawn(behavior);
  probe.expect_message(Event::Started);
  actor.tell(Command::Ping);
  probe.expect_message(Event::Pong);
}

#[test]
fn deferred_behavior_must_un_defer_underlying_when_wrapped_by_monitor() {
  let kit = ActorTestKit::new("DeferredSpec");
  let probe = kit.create_test_probe_named::<Event>("evt");
  let monitor_probe = kit.create_test_probe_named::<Command>("monitor");
  let behavior = Behaviors::monitor(monitor_probe.actor_ref().clone(), setup_started_target(probe.actor_ref().clone()));
  probe.expect_no_message();
  let actor = kit.spawn(behavior);
  probe.expect_message(Event::Started);
  actor.tell(Command::Ping);
  monitor_probe.expect_message(Command::Ping);
  probe.expect_message(Event::Pong);
}

#[test]
fn deferred_behavior_must_not_allow_setup_same() {
  let kit = ActorTestKit::new("DeferredSpec");
  let probe = kit.create_test_probe::<()>();
  let behavior = Behaviors::setup(|_: &mut dyn ActorContext<Command>| {
    Behaviors::setup(|_: &mut dyn ActorContext<Command>| Behaviors::same())
  });
  LoggingTestKit::error_cause_named(ACTOR_INITIALIZATION_EXCEPTION).expect(kit.system(), || {
    let actor = kit.spawn(behavior);
    probe.expect_terminated(&actor);
  });
}
