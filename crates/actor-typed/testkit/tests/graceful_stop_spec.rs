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

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/GracefulStopSpec.scala`.

use fraktor_actor_typed_kernel::behavior::{Behaviors, Signal};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const SYSTEM_NAME: &str = "GracefulStopSpec";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Done;

// GracefulStopSpec.scala L30-58:
// "properly stop the children and perform the cleanup"
#[test]
fn properly_stops_children_and_performs_cleanup() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe_named::<String>("probe");
  let probe_ref = probe.actor_ref().clone();

  let behavior = Behaviors::setup::<(), _>(move |context| {
    let child1_probe = probe_ref.clone();
    let _child1 = context.spawn(
      Behaviors::receive_signal::<(), _>(move |_, signal| match signal {
        | Signal::PostStop => {
          child1_probe.tell(String::from("child-done"));
          Behaviors::stopped()
        },
        | _ => Behaviors::unhandled(),
      }),
      "child1",
    );

    let child2_probe = probe_ref.clone();
    let _child2 = context.spawn(
      Behaviors::receive_signal::<(), _>(move |_, signal| match signal {
        | Signal::PostStop => {
          child2_probe.tell(String::from("child-done"));
          Behaviors::stopped()
        },
        | _ => Behaviors::unhandled(),
      }),
      "child2",
    );

    let parent_probe = probe_ref.clone();
    Behaviors::stopped_with_post_stop(move || {
      parent_probe.tell(String::from("parent-done"));
    })
  });

  let _parent = kit.spawn(behavior);
  probe.expect_message(String::from("child-done"));
  probe.expect_message(String::from("child-done"));
  probe.expect_message(String::from("parent-done"));
}

// GracefulStopSpec.scala L60-74:
// "properly perform the cleanup and stop itself for no children case"
#[test]
fn properly_performs_cleanup_and_stops_itself_for_no_children_case() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe_named::<Done>("probe");
  let probe_ref = probe.actor_ref().clone();

  let behavior = Behaviors::setup::<(), _>(move |_| {
    let done_probe = probe_ref.clone();
    Behaviors::stopped_with_post_stop(move || {
      done_probe.tell(Done);
    })
  });

  let _actor = kit.spawn(behavior);
  probe.expect_message(Done);
}
