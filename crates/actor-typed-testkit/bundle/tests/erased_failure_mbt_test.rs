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

//! Replay failure retention against the erased context of a running actor.

use std::{
  any::{Any, TypeId},
  collections::BTreeMap,
};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  internal::context::erased::ErasedActorContext,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, TestInbox};
use serde::Deserialize;

type Prefix = Vec<String>;

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Row {
  action: String,
  outer: String,
  nested: bool,
  result: String,
  startup: String,
}

#[derive(Debug)]
struct Divergence {
  run: String,
  step: usize,
  model: Row,
  actual: Row,
}

fn take(ctx: &mut dyn ErasedActorContext) -> &'static str {
  let Some(value) = ctx.take_behavior_on_failure_erased(TypeId::of::<Behavior<Prefix>>()) else { return "empty" };
  let behavior = value.downcast::<Behavior<Prefix>>().expect("outer behavior type");
  if behavior.is_same() {
    "same"
  } else if behavior.is_unhandled() {
    "unhandled"
  } else {
    "unexpected"
  }
}

fn apply(ctx: &mut dyn ErasedActorContext, action: &str) -> &'static str {
  let kept = match action {
    | "init" => return "empty",
    | "keep" => ctx.keep_behavior_on_failure_erased(Box::new(Behaviors::same::<Prefix>())),
    | "wrongKeep" => ctx.keep_behavior_on_failure_erased(Box::new(Behaviors::same::<u8>())),
    | "keepNested" | "wrongNested" => {
      let layers = vec![(1, Box::new(Behaviors::same::<u8>()) as Box<dyn Any + Send>)];
      if action == "keepNested" {
        ctx.keep_nested_behavior_on_failure_erased(layers, Box::new(Behaviors::unhandled::<Prefix>()))
      } else {
        ctx.keep_nested_behavior_on_failure_erased(layers, Box::new(Behaviors::unhandled::<u8>()))
      }
    },
    | "wrongTake" => {
      return if ctx.take_behavior_on_failure_erased(TypeId::of::<Behavior<u8>>()).is_none() {
        "empty"
      } else {
        "unexpected"
      }
    },
    | "take" => return take(ctx),
    | _ => panic!("unknown action {action}"),
  };
  if kept {
    "kept"
  } else {
    "rejected"
  }
}

fn drive(ctx: &mut dyn ErasedActorContext, actions: &[String]) -> &'static str {
  let mut result = "empty";
  for action in actions {
    result = apply(ctx, action);
  }
  result
}

// StartingChild inherits the erased trait defaults during setup.
fn startup_result(actions: Prefix) -> &'static str {
  let inbox = TestInbox::new();
  let reply = inbox.actor_ref().clone();
  let child: Behavior<Prefix> = Behaviors::setup(move |ctx| {
    reply.tell(drive(ctx.as_erased_context().unwrap(), &actions));
    Behaviors::ignore()
  });
  let mut parent = BehaviorTestKit::new(Behaviors::receive(move |ctx, ()| {
    ctx.spawn(child.clone(), "child");
    Behaviors::same()
  }));
  parent.run(());
  inbox.receive_message()
}

// A read consumes both slots. Replay each prefix twice to observe them independently.
fn observe(kit: &ActorTestKit, prefix: &Prefix) -> Row {
  let read = |inner: bool| {
    let probe = kit.create_test_probe::<(&str, &str)>();
    let reply = probe.actor_ref().clone();
    let actor = kit.spawn(Behaviors::receive(move |ctx, actions: Prefix| {
      let erased = ctx.as_erased_context().expect("runtime context");
      let result = drive(erased, &actions);
      let slot = if inner {
        match erased.take_nested_behavior_on_failure_erased(TypeId::of::<Behavior<u8>>(), 1) {
          | Some(value) if value.downcast_ref::<Behavior<u8>>().is_some_and(Behavior::is_same) => "present",
          | Some(_) => "unexpected",
          | None => "empty",
        }
      } else {
        take(erased)
      };
      reply.tell((result, slot));
      Behaviors::stopped()
    }));
    actor.tell(prefix.clone());
    probe.receive_message()
  };
  let (result, outer) = read(false);
  let (second, nested) = read(true);
  assert_eq!(result, second, "prefix {prefix:?}");
  assert_ne!(nested, "unexpected", "nested behavior at {prefix:?}");
  Row {
    startup: startup_result(prefix.clone()).into(),
    action: prefix.last().unwrap().clone(),
    outer: outer.into(),
    nested: nested == "present",
    result: result.into(),
  }
}

fn replay(json: &str) -> Result<(), Box<Divergence>> {
  let runs: BTreeMap<String, Vec<Row>> = serde_json::from_str(json).unwrap();
  assert!(!runs.is_empty(), "missing runs");
  let mut kit = ActorTestKit::new("ErasedFailure");
  for (run, rows) in runs {
    assert!(rows.len() > 1, "empty trace {run}");
    let mut prefix = vec![];
    for (step, model) in rows.into_iter().enumerate() {
      prefix.push(model.action.clone());
      let actual = observe(&kit, &prefix);
      if model != actual {
        kit.shutdown_test_kit();
        return Err(Box::new(Divergence { run, step, model, actual }));
      }
    }
  }
  kit.shutdown_test_kit();
  Ok(())
}

#[test]
fn erased_failure_replays_selected_runs() {
  replay(include_str!("erased_failure_traces.json")).unwrap();
}

#[test]
fn erased_failure_rejects_overwrite() {
  let d = replay(include_str!("erased_failure_overwrite_traces.json")).unwrap_err();
  assert_eq!(
    (d.run.as_str(), d.step, d.model.action.as_str(), d.model.outer.as_str(), d.actual.outer.as_str()),
    ("nestedWinsTest", 3, "keep", "same", "unhandled")
  );
}

#[test]
fn erased_failure_rejects_lost_layer() {
  let d = replay(include_str!("erased_failure_lost_layer_traces.json")).unwrap_err();
  assert_eq!(
    (d.run.as_str(), d.step, d.model.action.as_str(), d.model.nested, d.actual.nested),
    ("nestedWinsTest", 2, "keepNested", false, true)
  );
}

#[test]
fn erased_failure_rejects_repeat_take() {
  let d = replay(include_str!("erased_failure_repeat_take_traces.json")).unwrap_err();
  assert_eq!(
    (d.run.as_str(), d.step, d.model.action.as_str(), d.model.outer.as_str(), d.actual.outer.as_str()),
    ("firstWinsTest", 5, "take", "same", "empty")
  );
}
