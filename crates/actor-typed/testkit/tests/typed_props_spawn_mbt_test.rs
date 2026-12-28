// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! 1:1 MBT replay of `crates/actor-typed/kernel/specs/interface/typed_props_spawn_contract.qnt`
//! (#1337) against real `Props`, `DispatcherSelector`, `MailboxSelector`,
//! `BehaviorTestKit`, `Effect::Spawned`, and `Effect::SpawnedAnonymous`.

use std::collections::BTreeMap;

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  props::{ActorTags, DispatcherSelector, MailboxSelector, Props, PropsEntry, PropsLookup},
};
use fraktor_testkit_typed::behavior_test_kit::{effect::Effect, BehaviorTestKit};
use serde::Deserialize;

type RecordedEffect = (String, String, Vec<u8>, u8);

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
  current_props: Vec<u8>,
  effects: Vec<RecordedEffect>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Frame {
  action: String,
  current_props: Vec<u8>,
  effects: Vec<RecordedEffect>,
}

#[derive(Clone, Debug)]
enum ParentCmd {
  SpawnNamed { name: String, props: Props },
  SpawnAnonymous { props: Props },
}

fn parent_behavior() -> Behavior<ParentCmd> {
  Behaviors::receive(|context, cmd: ParentCmd| {
    match cmd {
      | ParentCmd::SpawnNamed { name, props } => {
        let _child = context.spawn_with_props(Behaviors::empty::<()>(), &name, props);
      },
      | ParentCmd::SpawnAnonymous { props } => {
        let _child = context.spawn_anonymous_with_props(Behaviors::empty::<()>(), props);
      },
    }
    Behaviors::same()
  })
}

fn encode_props(props: &Props) -> Vec<u8> {
  props
    .entries()
    .iter()
    .map(|entry| match entry {
      | PropsEntry::Dispatcher(DispatcherSelector::Default) => 1,
      | PropsEntry::Dispatcher(DispatcherSelector::SameAsParent) => 2,
      | PropsEntry::Dispatcher(DispatcherSelector::FromConfig(_)) => 3,
      | PropsEntry::Mailbox(MailboxSelector::Bounded(_)) => 4,
      | PropsEntry::Mailbox(MailboxSelector::FromConfig(_)) => 5,
      | PropsEntry::Tags(_) => 6,
    })
    .collect()
}

fn resolve_dispatcher_code(props: &Props) -> u8 {
  let codes: Vec<u8> = props.entries().iter().map(PropsEntry::dispatcher_code).collect();
  let pure_code = PropsLookup::resolve_dispatcher_code(&codes);
  let resolved_code = props.first_dispatcher_or_default().kind_code();
  assert_eq!(pure_code, resolved_code, "PropsLookup must agree with Props::first_dispatcher_or_default");
  resolved_code
}

struct Model {
  current_props: Props,
  testkit: BehaviorTestKit<ParentCmd>,
  recorded: Vec<RecordedEffect>,
}

impl Model {
  fn new() -> Self {
    Self { current_props: Props::empty(), testkit: BehaviorTestKit::new(parent_behavior()), recorded: Vec::new() }
  }

  fn snapshot(&self) -> Snapshot {
    Snapshot { current_props: encode_props(&self.current_props), effects: self.recorded.clone() }
  }

  fn apply(&mut self, action: &str) {
    if action == "init" || action == "resetProps" {
      self.current_props = Props::empty();
      return;
    }
    if let Some(arg) = action.strip_prefix("withDispatcher(").and_then(|s| s.strip_suffix(')')) {
      self.current_props = match arg {
        | "DispatcherDefault" => self.current_props.clone().with_dispatcher_default(),
        | "DispatcherSameAsParent" => self.current_props.clone().with_dispatcher_same_as_parent(),
        | "DispatcherFromConfig" => self.current_props.clone().with_dispatcher_from_config("cat"),
        | other => panic!("unknown dispatcher arg: {other}"),
      };
      return;
    }
    if let Some(arg) = action.strip_prefix("withMailbox(").and_then(|s| s.strip_suffix(')')) {
      self.current_props = match arg {
        | "MailboxBounded" => self.current_props.clone().with_mailbox(MailboxSelector::bounded(16)),
        | "MailboxFromConfig" => self.current_props.clone().with_mailbox_from_config("my-mailbox"),
        | other => panic!("unknown mailbox arg: {other}"),
      };
      return;
    }
    if let Some(raw) = action.strip_prefix("spawnNamed(").and_then(|s| s.strip_suffix(')')) {
      let name = raw.trim_matches('"').to_owned();
      self.testkit.run(ParentCmd::SpawnNamed { name, props: self.current_props.clone() });
      let effect = self.testkit.retrieve_effect();
      match effect {
        | Effect::Spawned(spawned) => {
          let props = spawned.props();
          self.recorded.push((
            "named".to_owned(),
            spawned.child_name().to_owned(),
            encode_props(props),
            resolve_dispatcher_code(props),
          ));
        },
        | other => panic!("expected Effect::Spawned, got {other:?}"),
      }
      return;
    }
    if action == "spawnAnonymous" {
      self.testkit.run(ParentCmd::SpawnAnonymous { props: self.current_props.clone() });
      let effect = self.testkit.retrieve_effect();
      match effect {
        | Effect::SpawnedAnonymous(spawned) => {
          let props = spawned.props();
          self.recorded.push(("anon".to_owned(), String::new(), encode_props(props), resolve_dispatcher_code(props)));
        },
        | other => panic!("expected Effect::SpawnedAnonymous, got {other:?}"),
      }
      return;
    }
    panic!("unknown action in typed_props_spawn trace: {action}");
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
    let expected = Snapshot { current_props: frame.current_props.clone(), effects: frame.effects.clone() };
    let actual = model.snapshot();
    if actual != expected {
      return Err(Box::new(ReplayMismatch { step, action: frame.action.clone(), expected, actual }));
    }
  }
  Ok(())
}

#[test]
fn typed_props_spawn_replays_the_runs() {
  let traces: BTreeMap<String, Vec<Frame>> =
    serde_json::from_str(include_str!("typed_props_spawn_traces.json")).expect("valid traces json");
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
fn typed_props_spawn_rejects_ignoring_props() {
  let traces: BTreeMap<String, Vec<Frame>> =
    serde_json::from_str(include_str!("typed_props_spawn_ignores_props_traces.json"))
      .expect("valid mutant traces json");
  assert!(!traces.is_empty());
  for (name, frames) in &traces {
    let Err(err) = replay(frames) else {
      panic!("ignores_props mutant run {name} must fail replay");
    };
    assert!(err.step > 0, "mutant run {name} must fail at a spawn step, got step 0");
    assert!(
      err.action.starts_with("spawnNamed(") || err.action == "spawnAnonymous",
      "mutant run {name} must fail at spawnNamed/spawnAnonymous, got step {} ({})",
      err.step,
      err.action
    );
    assert_eq!(
      err.actual.current_props, err.expected.current_props,
      "mutant run {name} must agree on current_props before comparing spawn effect props"
    );
    assert_eq!(err.actual.effects.len(), err.expected.effects.len(), "mutant run {name} must have same effect count");
    let expected_last = err.expected.effects.last().expect("expected spawn effect");
    let actual_last = err.actual.effects.last().expect("actual spawn effect");
    assert_eq!(actual_last.0, expected_last.0, "spawn kind must match");
    assert_eq!(actual_last.1, expected_last.1, "spawn child name must match");
    assert_eq!(actual_last.3, expected_last.3, "resolved dispatcher must match");
    assert!(expected_last.2.is_empty(), "mutant trace must record empty props [], got {:?}", expected_last.2);
    assert!(!actual_last.2.is_empty(), "real implementation must preserve non-empty props");
  }
}

#[test]
fn tags_have_a_distinct_entry_code_and_do_not_select_a_dispatcher() {
  let props = Props::empty().with_dispatcher_same_as_parent().with_tags(ActorTags::create("a"));
  assert_eq!(encode_props(&props), vec![6, 2]);
  assert_eq!(props.entries()[0].dispatcher_code(), 0);
  assert_eq!(resolve_dispatcher_code(&props), 2);
}
