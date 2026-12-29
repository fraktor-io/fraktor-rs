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

//! Replay child lookup, interceptor boundaries and classic context loans (#1242).

use fraktor_actor_typed_kernel::{
  behavior::Behaviors, context::ActorContext, internal::context::erased::ErasedActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit};
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  child: String,
  missing: bool,
  boundary: bool,
  lent: bool,
  callback: String,
}

fn observe(ctx: &mut dyn ErasedActorContext) -> Observation {
  let child = ctx.child("worker").map(|actor| actor.path().name().to_owned()).unwrap_or_default();
  let missing = ctx.child("other").is_some();
  let boundary = ctx.has_heterogeneous_boundary();
  let owner = ctx.self_ref().path().clone();
  let mut callback = String::new();
  let lent = ctx.lend_classic(&mut |classic| {
    if classic.self_ref().path() != owner {
      callback.push_str("wrong owner");
    } else if classic.child("worker").is_some() {
      callback.push_str("with child");
    } else {
      callback.push_str("empty");
    }
  });
  Observation { child, missing, boundary, lent, callback }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  StartActor,
  SpawnChild,
  CrossBoundary,
  LookupAgain,
}

#[derive(Debug, Deserialize)]
struct Step {
  action: Action,
  #[serde(flatten)]
  expected: Observation,
}

#[derive(Deserialize)]
struct Trace {
  #[serde(rename = "contextAccessTest")]
  steps: [Step; 5],
}

#[derive(Debug, PartialEq, Eq)]
struct Diverged {
  index: usize,
  action: Action,
  model: Observation,
  actor: Observation,
}

fn replay(json: &str) -> Option<Diverged> {
  let trace: Trace = serde_json::from_str(json).expect("context access trace");
  let mut kit = ActorTestKit::new("ErasedContextAccess");
  let probe = kit.create_test_probe::<Observation>();
  let out = probe.actor_ref().clone();
  let mut stub = BehaviorTestKit::new(Behaviors::receive(move |ctx, (): ()| {
    out.tell(observe(ctx.as_erased_context().expect("stub")));
    Behaviors::same()
  }));

  let out = probe.actor_ref().clone();
  let monitor = kit.system().ignore_ref::<()>();
  let actor = kit.spawn(Behaviors::receive(move |ctx: &mut dyn ActorContext<Action>, action| {
    if action == Action::SpawnChild {
      ctx.spawn(Behaviors::ignore::<u8>(), "worker");
    }
    out.tell(observe(ctx.as_erased_context().expect("live actor")));
    if action != Action::SpawnChild {
      return Behaviors::same();
    }
    let nested_out = out.clone();
    let inner = Behaviors::receive(move |inner, (): ()| {
      nested_out.tell(observe(inner.as_erased_context().expect("transformed actor")));
      Behaviors::same()
    });
    Behaviors::monitor(monitor.clone(), inner).transform_messages(|_: Action| Some(()))
  }));

  let mut mismatch = None;
  for (index, step) in trace.steps.into_iter().enumerate() {
    match step.action {
      | Action::Init => stub.run(()),
      | action => actor.tell(action),
    }
    let actual = probe.receive_message();
    if step.expected != actual {
      mismatch = Some(Diverged { index, action: step.action, model: step.expected, actor: actual });
      break;
    }
  }
  kit.shutdown_test_kit();
  mismatch
}

#[test]
fn replays_context_access() {
  assert_eq!(replay(include_str!("erased_context_access_traces.json")), None);
}

#[test]
fn rejects_lost_child() {
  let Diverged { index, action, model, actor } =
    replay(include_str!("erased_context_access_lost_child_traces.json")).expect("child mismatch");
  assert_eq!((index, action, model.child.as_str(), actor.child.as_str()), (2, Action::SpawnChild, "", "worker"));
}

#[test]
fn rejects_lost_boundary() {
  let Diverged { index, action, model, actor } =
    replay(include_str!("erased_context_access_lost_boundary_traces.json")).expect("boundary mismatch");
  assert_eq!((index, action, model.boundary, actor.boundary), (3, Action::CrossBoundary, false, true));
}

#[test]
fn rejects_stub_lends() {
  let Diverged { index, action, model, actor } =
    replay(include_str!("erased_context_access_stub_lends_traces.json")).expect("loan mismatch");
  assert_eq!((index, action, model.lent, actor.lent), (0, Action::Init, true, false));
}

#[test]
fn rejects_skipped_callback() {
  let Diverged { index, action, model, actor } =
    replay(include_str!("erased_context_access_skipped_callback_traces.json")).expect("callback mismatch");
  assert_eq!((index, action, model.callback.as_str(), actor.callback.as_str()), (1, Action::StartActor, "", "empty"));
}
