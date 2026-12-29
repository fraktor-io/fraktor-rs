// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay live child startup and both directions through a heterogeneous interceptor stack.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  context::ActorContext,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, TestInbox},
};
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq)]
enum Current {
  Absent,
  Byte,
  Word,
  DoubleWord,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Observation {
  action: String,
  depth: usize,
  current: Current,
}

fn observe<T: Send + 'static>(ctx: &mut dyn ActorContext<T>, action: &str) -> Observation {
  let erased = ctx.as_erased_context().expect("typed context must expose its erased view");
  let current = match erased.current_behavior_erased() {
    | None => Current::Absent,
    | Some(value) if value.is::<Behavior<u8>>() => Current::Byte,
    | Some(value) if value.is::<Behavior<u16>>() => Current::Word,
    | Some(value) if value.is::<Behavior<u32>>() => Current::DoubleWord,
    | Some(_) => panic!("unexpected erased behavior type at {action}"),
  };
  Observation { action: action.into(), depth: erased.nesting_depth(), current }
}

struct Widen {
  observations: ActorRef<Observation>,
  enter: &'static str,
  leave: &'static str,
}

impl<O: Send + 'static, I: From<O> + Send + 'static> BehaviorInterceptor<O, I> for Widen {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<O>,
    message: O,
    target: &ReceiveTarget<'_, I>,
  ) -> Result<PartialReceive<I>, ActorError> {
    self.observations.tell(observe(ctx, self.enter));
    let result = target.apply(ctx, I::from(message));
    self.observations.tell(observe(ctx, self.leave));
    result
  }
}

fn starting_child() -> Observation {
  let inbox = TestInbox::new();
  let report = inbox.actor_ref().clone();
  let parent = Behaviors::receive(move |ctx, ()| {
    let report = report.clone();
    ctx.spawn(
      Behaviors::setup(move |child| {
        report.tell(observe(child, "init"));
        Behaviors::empty::<u8>()
      }),
      "starting",
    );
    Behaviors::same()
  });
  BehaviorTestKit::new(parent).run(());
  inbox.receive_message()
}

fn live_child_stack() -> Vec<Observation> {
  let mut kit = ActorTestKit::new("ErasedContextStack");
  let probe = kit.create_test_probe::<Observation>();
  let leaf_report = probe.actor_ref().clone();
  let leaf = Behaviors::receive(move |ctx, _: u32| {
    leaf_report.tell(observe(ctx, "enterLeaf"));
    Behaviors::same()
  });
  let middle_report = probe.actor_ref().clone();
  let middle: Behavior<u16> = Behaviors::intercept(
    move || Widen { observations: middle_report.clone(), enter: "enterMiddle", leave: "returnMiddle" },
    leaf,
  );
  let root_report = probe.actor_ref().clone();
  let root: Behavior<u8> = Behaviors::intercept(
    move || Widen { observations: root_report.clone(), enter: "receiveRoot", leave: "returnRoot" },
    middle,
  );
  let setup_report = probe.actor_ref().clone();
  let behavior = Behaviors::setup(move |ctx| {
    setup_report.tell(observe(ctx, "init"));
    root.clone()
  });
  kit.spawn(behavior).tell(7);
  let observations = (0..6).map(|_| probe.receive_message()).collect();
  kit.shutdown_test_kit();
  observations
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Trace {
  nested_delivery_test: [Observation; 6],
}

fn replay(json: &str) -> Result<(), (usize, Observation, Observation)> {
  let trace: Trace = serde_json::from_str(json).expect("Quint nested delivery trace");
  for (index, (expected, observed)) in trace.nested_delivery_test.into_iter().zip(live_child_stack()).enumerate() {
    if expected != observed {
      return Err((index + 1, expected, observed));
    }
  }
  Ok(())
}

#[test]
fn replays_erased_context_stack() {
  replay(include_str!("erased_context_stack_traces.json")).unwrap();
}

#[test]
fn stub_starting_child_has_no_current_behavior() {
  let observed = starting_child();
  assert_eq!((observed.action.as_str(), observed.depth, observed.current), ("init", 0, Current::Absent));
}

#[test]
fn rejects_outer_behavior_at_leaf() {
  let (step, expected, observed) = replay(include_str!("erased_context_stack_outer_behavior_traces.json")).unwrap_err();
  assert_eq!((step, observed.action.as_str()), (4, "enterLeaf"));
  assert_eq!((expected.current, observed.current), (Current::Byte, Current::DoubleWord));
}

#[test]
fn rejects_stale_depth_on_return() {
  let (step, expected, observed) = replay(include_str!("erased_context_stack_stale_depth_traces.json")).unwrap_err();
  assert_eq!((step, observed.action.as_str()), (6, "returnRoot"));
  assert_eq!((expected.depth, observed.depth), (1, 0));
}
