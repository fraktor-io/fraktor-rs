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

//! Replay nested_failure.qnt through the actor adapter during a single message turn.

use std::{any::TypeId, collections::BTreeMap};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  internal::context::erased::ErasedActorContext,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
struct Snapshot {
  result: String,
  outer: bool,
  first: bool,
  second: bool,
}

#[derive(Deserialize)]
struct Frame {
  action: String,
  #[serde(flatten)]
  expected: Snapshot,
}

type Prefix = Vec<String>;

fn take<T: 'static>(ctx: &mut dyn ErasedActorContext, depth: usize) -> &'static str {
  let Some(value) = ctx.take_nested_behavior_on_failure_erased(TypeId::of::<Behavior<T>>(), depth) else {
    return "none";
  };
  if value.downcast_ref::<Behavior<u8>>().is_some_and(Behavior::is_same) {
    "u8"
  } else if value.downcast_ref::<Behavior<u16>>().is_some_and(Behavior::is_unhandled) {
    "u16"
  } else {
    panic!("unexpected nested behavior at depth {depth}")
  }
}

fn execute(ctx: &mut dyn ErasedActorContext, prefix: &[String]) -> &'static str {
  let mut result = "none";
  for action in prefix {
    result = match action.as_str() {
      | "init" => {
        ctx.forget_behavior_on_failure();
        "none"
      },
      | "save" => {
        let saved = ctx.keep_nested_behavior_on_failure_erased(
          vec![(1, Box::new(Behaviors::same::<u8>())), (2, Box::new(Behaviors::unhandled::<u16>()))],
          Box::new(Behaviors::same::<Prefix>()),
        );
        if saved {
          "saved"
        } else {
          "refused"
        }
      },
      | "take(1, 8)" => take::<u8>(ctx, 1),
      | "take(2, 16)" => take::<u16>(ctx, 2),
      | "take(3, 8)" => take::<u8>(ctx, 3),
      | "take(2, 32)" => take::<u32>(ctx, 2),
      | "take(1, 16)" => take::<u16>(ctx, 1),
      | other => panic!("unknown action {other}"),
    };
  }
  result
}

// All three reads consume the saved stack. Restore the same prefix before each read.
fn observe(ctx: &mut dyn ErasedActorContext, prefix: &[String]) -> Snapshot {
  let result = execute(ctx, prefix).to_owned();
  let outer = ctx.take_behavior_on_failure_erased(TypeId::of::<Behavior<Prefix>>()).is_some();
  execute(ctx, prefix);
  let first = take::<u8>(ctx, 1) == "u8";
  execute(ctx, prefix);
  let second = take::<u16>(ctx, 2) == "u16";
  Snapshot { result, outer, first, second }
}

fn replay(json: &str) -> Result<(), (String, usize, String, Snapshot, Snapshot)> {
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).unwrap();
  let mut kit = ActorTestKit::new("NestedFailure");
  let probe = kit.create_test_probe::<Snapshot>();
  let reply = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::receive(move |ctx, prefix: Prefix| {
    reply.tell(observe(ctx.as_erased_context().expect("real adapter"), &prefix));
    Behaviors::same()
  }));
  let outcome = runs.into_iter().try_for_each(|(name, frames)| {
    let mut prefix = Vec::new();
    for (step, frame) in frames.into_iter().enumerate() {
      prefix.push(frame.action.clone());
      actor.tell(prefix.clone());
      let actual = probe.receive_message();
      if actual != frame.expected {
        return Err((name, step, frame.action, frame.expected, actual));
      }
    }
    Ok(())
  });
  kit.shutdown_test_kit();
  outcome
}

#[test]
fn nested_failure_replays_the_runs() {
  replay(include_str!("nested_failure_traces.json")).unwrap();
}

#[test]
fn rejects_wrong_depth() {
  let (run, step, action, expected, actual) =
    replay(include_str!("nested_failure_wrong_depth_traces.json")).unwrap_err();
  assert_eq!((run.as_str(), step, action.as_str()), ("depthTest", 2, "take(3, 8)"));
  assert_eq!((expected.result.as_str(), actual.result.as_str()), ("u8", "none"));
}

#[test]
fn rejects_wrong_type() {
  let (run, step, action, expected, actual) =
    replay(include_str!("nested_failure_wrong_type_traces.json")).unwrap_err();
  assert_eq!((run.as_str(), step, action.as_str()), ("typeTest", 3, "take(2, 32)"));
  assert_eq!((expected.result.as_str(), actual.result.as_str()), ("u16", "none"));
}

#[test]
fn rejects_stale_outer() {
  let (run, step, action, expected, actual) =
    replay(include_str!("nested_failure_stale_outer_traces.json")).unwrap_err();
  assert_eq!((run.as_str(), step, action.as_str()), ("depthTest", 3, "take(2, 16)"));
  assert_eq!((expected.outer, actual.outer), (true, false));
}

#[test]
fn rejects_stale_sibling() {
  let (run, step, action, expected, actual) =
    replay(include_str!("nested_failure_stale_sibling_traces.json")).unwrap_err();
  assert_eq!((run.as_str(), step, action.as_str()), ("depthTest", 3, "take(2, 16)"));
  assert_eq!((expected.first, actual.first), (true, false));
}
