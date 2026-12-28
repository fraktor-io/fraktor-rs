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

//! 1:1 real-path MBT replay of `crates/actor-typed/kernel/specs/interface/spawn_protocol_contract.qnt`
//! (#426) against a real `ActorSystem` whose guardian runs `SpawnProtocol::behavior()`.

use std::{collections::BTreeMap, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  props::Props,
  spawn_protocol::{SpawnCommand, SpawnProtocol},
};
use fraktor_testkit_typed::{test_probe::TestProbe, TestKitSettings};
use serde::Deserialize;

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
  children: Vec<String>,
  anon_seq: usize,
  last_reply_name: String,
  last_spawn_kind: String,
  spawn_count: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Frame {
  action: String,
  children: Vec<String>,
  anon_seq: usize,
  last_reply_name: String,
  last_spawn_kind: String,
  spawn_count: usize,
}

#[derive(Clone, Debug)]
enum ChildCmd {
  Stop,
}

fn child_behavior() -> Behavior<ChildCmd> {
  Behaviors::receive_message(|cmd: ChildCmd| match cmd {
    | ChildCmd::Stop => Behaviors::stopped(),
  })
}

struct Model {
  system: ActorSystem<SpawnCommand>,
  reply_probe: TestProbe<ActorRef<ChildCmd>>,
  watch_probe: TestProbe<()>,
  live_children: BTreeMap<String, ActorRef<ChildCmd>>,
  anon_seq: usize,
  last_reply_name: String,
  last_spawn_kind: String,
  spawn_count: usize,
}

impl Model {
  fn new() -> Self {
    let settings = TestKitSettings::new();
    let system = ActorSystem::new(SpawnProtocol::behavior(), "SpawnProtocolMbt", Arc::new(ChannelBoundary::new()));
    let reply_probe = TestProbe::<ActorRef<ChildCmd>>::with_settings(&system, "replyProbe", settings);
    let watch_probe = TestProbe::<()>::with_settings(&system, "watchProbe", settings);
    Self {
      system,
      reply_probe,
      watch_probe,
      live_children: BTreeMap::new(),
      anon_seq: 0,
      last_reply_name: String::new(),
      last_spawn_kind: String::from("none"),
      spawn_count: 0,
    }
  }

  fn snapshot(&self) -> Snapshot {
    Snapshot {
      children: self.live_children.keys().cloned().collect(),
      anon_seq: self.anon_seq,
      last_reply_name: self.last_reply_name.clone(),
      last_spawn_kind: self.last_spawn_kind.clone(),
      spawn_count: self.spawn_count,
    }
  }

  fn spawn_child(&mut self, requested_name: &str) {
    self.system.tell(SpawnProtocol::spawn(
      child_behavior(),
      requested_name,
      Props::empty(),
      self.reply_probe.actor_ref().clone(),
    ));
    self.system.classic().downgrade().run_until_idle();
    let child = self.reply_probe.receive_message();
    let actual_name = child.path().name().to_owned();
    let is_anon = actual_name.starts_with('$');
    if is_anon {
      self.anon_seq += 1;
      self.last_spawn_kind = String::from("anon");
    } else {
      self.last_spawn_kind = String::from("named");
    }
    self.last_reply_name = actual_name.clone();
    self.spawn_count += 1;
    self.live_children.insert(actual_name, child);
  }

  fn stop_child(&mut self, name: &str) {
    let child = self.live_children.remove(name).unwrap_or_else(|| panic!("child {name} must exist before stopChild"));
    child.tell(ChildCmd::Stop);
    self.system.classic().downgrade().run_until_idle();
    self.watch_probe.expect_terminated(&child);
    self.system.classic().downgrade().run_until_idle();
  }

  fn apply(&mut self, action: &str) {
    if action == "init" {
      return;
    }
    if let Some(raw) = action.strip_prefix("spawnNamed(").and_then(|s| s.strip_suffix(')')) {
      let base = raw.trim_matches('"');
      self.spawn_child(base);
      return;
    }
    if action == "spawnAnonymous" {
      self.spawn_child("");
      return;
    }
    if let Some(raw) = action.strip_prefix("stopChild(").and_then(|s| s.strip_suffix(')')) {
      let name = raw.trim_matches('"');
      self.stop_child(name);
      return;
    }
    panic!("unknown action in spawn_protocol trace: {action}");
  }

  fn shutdown(self) {
    self.system.terminate();
    self.system.classic().downgrade().run_until_idle();
  }
}

#[derive(Debug)]
struct ReplayMismatch {
  step: usize,
  action: String,
  expected: Snapshot,
  actual: Snapshot,
}

fn replay(frames: &[Frame]) -> Result<(), Box<ReplayMismatch>> {
  let mut model = Model::new();
  for (step, frame) in frames.iter().enumerate() {
    model.apply(&frame.action);
    let expected = Snapshot {
      children: frame.children.clone(),
      anon_seq: frame.anon_seq,
      last_reply_name: frame.last_reply_name.clone(),
      last_spawn_kind: frame.last_spawn_kind.clone(),
      spawn_count: frame.spawn_count,
    };
    let actual = model.snapshot();
    if actual != expected {
      model.shutdown();
      return Err(Box::new(ReplayMismatch { step, action: frame.action.clone(), expected, actual }));
    }
  }
  model.shutdown();
  Ok(())
}

#[test]
fn spawn_protocol_replays_the_runs() {
  let traces: BTreeMap<String, Vec<Frame>> =
    serde_json::from_str(include_str!("spawn_protocol_traces.json")).expect("valid traces json");
  assert!(!traces.is_empty());
  for (name, frames) in &traces {
    if let Err(err) = replay(frames) {
      panic!(
        "run {name} failed at step {} ({}):\n  expected: {:?}\n  actual:   {:?}",
        err.step, err.action, err.expected, err.actual
      );
    }
  }
}

#[test]
fn spawn_protocol_rejects_skip_collision_suffix() {
  let traces: BTreeMap<String, Vec<Frame>> =
    serde_json::from_str(include_str!("spawn_protocol_skip_collision_suffix_traces.json"))
      .expect("valid mutant traces json");
  assert!(!traces.is_empty());
  for (name, frames) in &traces {
    let Err(err) = replay(frames) else {
      panic!("skip_collision_suffix mutant run {name} must fail replay");
    };
    assert_eq!(err.step, 2, "mutant {name} must fail on the colliding second spawnNamed");
    assert_eq!(err.action, "spawnNamed(\"child\")");
    assert_eq!(err.expected.last_reply_name, "child");
    assert_eq!(err.actual.last_reply_name, "child-1");
  }
}

#[test]
fn spawn_protocol_rejects_empty_name_spawns_named() {
  let traces: BTreeMap<String, Vec<Frame>> =
    serde_json::from_str(include_str!("spawn_protocol_empty_name_spawns_named_traces.json"))
      .expect("valid mutant traces json");
  assert!(!traces.is_empty());
  for (name, frames) in &traces {
    let Err(err) = replay(frames) else {
      panic!("empty_name_spawns_named mutant run {name} must fail replay");
    };
    assert_eq!(err.step, 1, "mutant {name} must fail on the first spawnAnonymous");
    assert_eq!(err.action, "spawnAnonymous");
    assert_eq!(err.expected.last_spawn_kind, "named");
    assert_eq!(err.actual.last_spawn_kind, "anon");
  }
}

#[test]
fn spawn_protocol_rejects_stale_stopped_child_blocks_reuse() {
  let traces: BTreeMap<String, Vec<Frame>> =
    serde_json::from_str(include_str!("spawn_protocol_stale_stopped_child_blocks_reuse_traces.json"))
      .expect("valid mutant traces json");
  assert!(!traces.is_empty());
  for (name, frames) in &traces {
    let Err(err) = replay(frames) else {
      panic!("stale_stopped_child_blocks_reuse mutant run {name} must fail replay");
    };
    assert_eq!(err.step, 3, "mutant {name} must fail on stopChild(\"child-1\")");
    assert_eq!(err.action, "stopChild(\"child-1\")");
    assert_eq!(err.expected.children, vec!["child", "child-1"]);
    assert_eq!(err.actual.children, vec!["child"]);
  }
}
