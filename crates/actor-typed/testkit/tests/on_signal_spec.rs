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

//! Ported from Pekko's `OnSignalSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/OnSignalSpec.scala`).
//!
//! The original generates two cases for each of 0 and 2 children; each is a
//! test here. Pekko's `Behavior[Nothing]` is a behavior of `Infallible`.
//!
//! A system that a test creates itself is not run by dispatcher threads, as
//! Pekko's is: the test delivers its messages until it is idle before it
//! waits on the probe of the test kit's system.

use std::{convert::Infallible, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Clone, Debug, PartialEq)]
struct Done;

#[test]
fn an_actor_on_signal_behavior_must_correctly_install_the_signal_handler() {
  let kit = ActorTestKit::new("OnSignalSpec");
  let probe = kit.create_test_probe_named::<Done>("probe");
  let reply = probe.actor_ref().clone();
  let behavior = Behaviors::setup(move |context: &mut dyn ActorContext<Infallible>| {
    let stopped_child: ActorRef<Infallible> = context.spawn(Behaviors::stopped(), "stopped-child");
    context.watch(&stopped_child);
    let reply = reply.clone();
    Behaviors::receive_signal(move |_, signal| match signal {
      | Signal::Terminated(terminated) if terminated.actor_ref() == &stopped_child => {
        reply.tell(Done);
        Behaviors::stopped()
      },
      | _ => Behaviors::unhandled(),
    })
  });
  kit.spawn(behavior);
  probe.expect_message(Done);
}

/// `OnSignalSpec.stopper`.
fn stopper(probe: ActorRef<Done>, children: usize) -> Behavior<String> {
  Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    for i in 0..children {
      let _child: ActorRef<String> =
        context.spawn(Behaviors::receive_message(|_: String| Behaviors::same()), &i.to_string());
    }
    let probe = probe.clone();
    Behaviors::receive_with_signal(
      |_, message: String| if message == "stop" { Behaviors::stopped() } else { Behaviors::unhandled() },
      move |_, signal| {
        if *signal == Signal::PostStop {
          probe.tell(Done);
          Behaviors::same()
        } else {
          Behaviors::unhandled()
        }
      },
    )
  })
}

fn execute_post_stop_for_child(children: usize) {
  let kit = ActorTestKit::new("OnSignalSpec");
  let probe = kit.create_test_probe_named::<Done>("post-stop-child");
  let stopper_ref = kit.spawn(stopper(probe.actor_ref().clone(), children));
  stopper_ref.tell(String::from("stop"));
  probe.expect_message(Done);
}

fn execute_post_stop_for_guardian_behavior(children: usize) {
  let kit = ActorTestKit::new("OnSignalSpec");
  let probe = kit.create_test_probe_named::<Done>("post-stop-probe");
  let system = ActorSystem::new(stopper(probe.actor_ref().clone(), children), "work", Arc::new(ChannelBoundary::new()));
  system.tell(String::from("stop"));
  system.classic().downgrade().run_until_idle();
  probe.expect_message(Done);
}

#[test]
fn an_actor_on_signal_behavior_must_execute_post_stop_for_child_0() {
  execute_post_stop_for_child(0);
}

#[test]
fn an_actor_on_signal_behavior_must_execute_post_stop_for_guardian_behavior_0() {
  execute_post_stop_for_guardian_behavior(0);
}

#[test]
fn an_actor_on_signal_behavior_must_execute_post_stop_for_child_2() {
  execute_post_stop_for_child(2);
}

#[test]
fn an_actor_on_signal_behavior_must_execute_post_stop_for_guardian_behavior_2() {
  execute_post_stop_for_guardian_behavior(2);
}
