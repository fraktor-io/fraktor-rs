// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay `TypedActorContextOps::actor_of_named` and `to_classic` against a
//! real typed actor backed by the classic kernel.

use std::collections::BTreeMap;

use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext as ClassicActorContext;
use fraktor_actor_kernel::kernel::actor::Props as ClassicProps;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorContextOps,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
  has_alpha: bool,
  has_beta: bool,
  last_outcome: String,
  classic_self_matched: bool,
  classic_observed: Vec<String>,
}

#[derive(Deserialize)]
struct Frame {
  action: String,
  #[serde(flatten)]
  expected: Snapshot,
}

struct IdleClassicChild;

impl Actor for IdleClassicChild {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn idle_classic_props() -> ClassicProps {
  ClassicProps::new(|| IdleClassicChild)
}

fn spawn_named_child(ctx: &mut dyn ActorContext<String>, name: &str, flag: &mut bool, last_outcome: &mut String) {
  let own_path = ctx.self_ref().path().clone();
  let created = ctx.actor_of_named(idle_classic_props(), name).expect("a running typed actor has a classic context");
  match created {
    | Ok(child) => {
      assert_eq!(child.path().name(), name);
      assert_eq!(child.path().parent(), own_path);
      *flag = true;
      *last_outcome = format!("started:{name}");
    },
    | Err(ActorCreationError::InvalidName(_)) => {
      *last_outcome = format!("duplicate:{name}");
    },
    | Err(other) => panic!("unexpected creation error for {name}: {other}"),
  }
}

fn parent_behavior(reports: ActorRef<Snapshot>) -> Behavior<String> {
  parent_behavior_with(
    Snapshot {
      has_alpha: false,
      has_beta: false,
      last_outcome: String::from("init"),
      classic_self_matched: false,
      classic_observed: Vec::new(),
    },
    reports,
  )
}

fn parent_behavior_with(state: Snapshot, reports: ActorRef<Snapshot>) -> Behavior<String> {
  Behaviors::receive(move |ctx: &mut dyn ActorContext<String>, action: String| {
    let mut next = state.clone();
    match action.as_str() {
      | "init" => {},
      | "spawnAlpha" => spawn_named_child(ctx, "alpha", &mut next.has_alpha, &mut next.last_outcome),
      | "spawnBeta" => spawn_named_child(ctx, "beta", &mut next.has_beta, &mut next.last_outcome),
      | "inspectClassic" => {
        let own_path = ctx.self_ref().path().clone();
        let (matched, mut observed) = ctx
          .to_classic(|classic| {
            let matched = classic.self_ref().path() == own_path;
            let names = classic.children().into_iter().map(|child| child.path().name().to_owned()).collect::<Vec<_>>();
            (matched, names)
          })
          .expect("a running typed actor lends its classic context");
        observed.sort();
        next.classic_self_matched = matched;
        next.classic_observed = observed;
        next.last_outcome = String::from("classic:self");
      },
      | unknown => panic!("unknown action {unknown}"),
    }
    reports.tell(next.clone());
    parent_behavior_with(next, reports.clone())
  })
}

type Divergence = Box<(String, usize, String, Snapshot, Snapshot)>;

fn replay(json: &str) -> Result<(), Divergence> {
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).unwrap();
  for (run, frames) in runs {
    let mut kit = ActorTestKit::new("TypedClassicNamedSpawn");
    let probe = kit.create_test_probe::<Snapshot>();
    let parent = kit.spawn(parent_behavior(probe.actor_ref().clone()));
    for (step, Frame { action, expected }) in frames.into_iter().enumerate() {
      parent.tell(action.clone());
      let actual = probe.receive_message();
      if actual != expected {
        kit.shutdown_test_kit();
        return Err(Box::new((run, step, action, expected, actual)));
      }
    }
    kit.shutdown_test_kit();
  }
  Ok(())
}

#[test]
fn typed_classic_named_spawn_replays_the_runs() {
  replay(include_str!("typed_classic_named_spawn_traces.json")).unwrap();
}

#[test]
fn rejects_duplicate_accepted() {
  let (run, step, action, expected, actual) =
    *replay(include_str!("typed_classic_named_spawn_duplicate_accepted_traces.json")).unwrap_err();
  assert_eq!(run, "namedSpawnAndDuplicateTest");
  assert_eq!(step, 2);
  assert_eq!(action, "spawnAlpha");
  assert_eq!(expected.last_outcome, "started:alpha");
  assert_eq!(actual.last_outcome, "duplicate:alpha");
}

#[test]
fn rejects_wrong_classic_self() {
  let (run, step, action, expected, actual) =
    *replay(include_str!("typed_classic_named_spawn_wrong_classic_self_traces.json")).unwrap_err();
  assert_eq!(run, "inspectBeforeAndAfterSpawnTest");
  assert_eq!(step, 1);
  assert_eq!(action, "inspectClassic");
  assert!(!expected.classic_self_matched);
  assert!(actual.classic_self_matched);
}

#[test]
fn rejects_missing_classic_child() {
  let (run, step, action, expected, actual) =
    *replay(include_str!("typed_classic_named_spawn_missing_classic_child_traces.json")).unwrap_err();
  assert_eq!(run, "namedSpawnAndDuplicateTest");
  assert_eq!(step, 4);
  assert_eq!(action, "inspectClassic");
  assert_eq!(expected.classic_observed, ["alpha"]);
  assert_eq!(actual.classic_observed, ["alpha", "beta"]);
}
