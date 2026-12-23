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

//! What the parent of a typed actor hears when a supervisor stops the actor
//! because it failed to start.
//!
//! `SupervisorStrategy.stop` answers a failed start with a failed behavior
//! (`Supervision.scala:148-155`), and `ActorAdapter.preStart` only stops the
//! actor then (`ActorAdapter.scala:303-311`), so the parent sees `Terminated`.
//! The same failure in a running actor is thrown to the parent
//! (`ActorAdapter.scala:172-176`), which sees `ChildFailed`. Pekko has no test
//! for the first case.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestException};

/// Spawns and watches `child`, sends it one message, and reports how it ended.
fn parent(child: Behavior<()>, seen: ActorRef<&'static str>) -> Behavior<()> {
  Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let child = ctx.spawn(child.clone(), "child");
    ctx.watch(&child);
    child.tell(());
    let seen = seen.clone();
    Behaviors::receive_signal(move |_ctx, signal: &Signal| {
      match signal {
        | Signal::ChildFailed(_) => seen.tell("child-failed"),
        | Signal::Terminated(_) => seen.tell("terminated"),
        | _ => return Behaviors::unhandled(),
      }
      Behaviors::same()
    })
  })
}

fn failure() -> ActorError {
  ActorError::from(TestException::new("fails"))
}

fn ending_of(name: &str, child: Behavior<()>) -> &'static str {
  let kit = ActorTestKit::new(name);
  let seen = kit.create_test_probe::<&'static str>();
  kit.spawn(parent(child, seen.actor_ref().clone()));
  let ending = seen.receive_message();
  seen.expect_no_message();
  ending
}

#[test]
fn a_child_that_its_supervisor_stops_after_a_failed_start_has_terminated() {
  let failing = Behaviors::try_setup(|_ctx| Err(failure()));
  let child = failing.on_failure::<TestException>(SupervisorStrategy::stop());
  assert_eq!(ending_of("start-failure-stop", child), "terminated");
}

#[test]
fn a_child_that_fails_to_start_past_its_supervisor_has_failed() {
  let failing = Behaviors::try_setup(|_ctx| Err(failure()));
  assert_eq!(ending_of("start-failure-escalates", failing), "child-failed");
}

#[test]
fn a_running_child_that_its_supervisor_stops_has_failed() {
  let failing = Behaviors::try_receive(|_ctx, _message: ()| Err(failure()));
  let child = failing.on_failure::<TestException>(SupervisorStrategy::stop());
  assert_eq!(ending_of("running-failure-stop", child), "child-failed");
}
