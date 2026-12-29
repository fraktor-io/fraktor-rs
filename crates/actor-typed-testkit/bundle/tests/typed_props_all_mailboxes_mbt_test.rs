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

//! 1:1 MBT replay of `crates/actor-typed/kernel/specs/interface/typed_props_all_mailboxes_contract.qnt`
//! (#1473) against `Props::all_mailboxes`, verifying head-to-tail order and
//! multiplicity across empty props, repeated mailbox selectors, and interleaved
//! dispatcher settings.

use std::collections::BTreeMap;

use fraktor_actor_typed_kernel::props::{DispatcherSelector, MailboxSelector, Props, PropsEntry};
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Row {
  action: String,
  entries: Vec<String>,
  mailboxes: Vec<String>,
}

#[derive(Debug)]
struct Divergence {
  run: String,
  step: usize,
  model: Row,
  actual: Row,
}

fn encode_mailbox(selector: &MailboxSelector) -> &'static str {
  match selector {
    | MailboxSelector::Bounded(16) => "m_b16",
    | MailboxSelector::Bounded(32) => "m_b32",
    | MailboxSelector::FromConfig(path) if path == "my-mailbox" => "m_cfg",
    | other => panic!("unexpected mailbox selector: {other:?}"),
  }
}

fn encode_entry(entry: &PropsEntry) -> &'static str {
  match entry {
    | PropsEntry::Mailbox(selector) => encode_mailbox(selector),
    | PropsEntry::Dispatcher(DispatcherSelector::Default) => "d_default",
    | PropsEntry::Dispatcher(DispatcherSelector::FromConfig(path)) if path == "my-dispatcher" => "d_cfg",
    | PropsEntry::Dispatcher(DispatcherSelector::SameAsParent) => "d_parent",
    | other => panic!("unexpected props entry: {other:?}"),
  }
}

fn apply(props: Props, action: &str) -> Props {
  match action {
    | "init" => Props::empty(),
    | "withMailboxBounded16" => props.with_mailbox(MailboxSelector::bounded(16)),
    | "withMailboxBounded32" => props.with_mailbox(MailboxSelector::bounded(32)),
    | "withMailboxFromConfig" => props.with_mailbox_from_config("my-mailbox"),
    | "withDispatcherDefault" => props.with_dispatcher_default(),
    | "withDispatcherFromConfig" => props.with_dispatcher_from_config("my-dispatcher"),
    | "withDispatcherSameAsParent" => props.with_dispatcher_same_as_parent(),
    | other => panic!("unknown action in typed_props_all_mailboxes trace: {other}"),
  }
}

fn observe(props: &Props, action: &str) -> Row {
  Row {
    action: action.to_owned(),
    entries: props.entries().iter().map(|entry| encode_entry(entry).to_owned()).collect(),
    mailboxes: props.all_mailboxes().iter().map(|selector| encode_mailbox(selector).to_owned()).collect(),
  }
}

fn replay_run(run: &str, rows: &[Row]) -> Result<(), Box<Divergence>> {
  assert!(rows.len() > 1, "empty trace {run}");
  let mut props = Props::empty();
  for (step, model) in rows.iter().enumerate() {
    props = apply(props, &model.action);
    let actual = observe(&props, &model.action);
    if *model != actual {
      return Err(Box::new(Divergence {
        run: run.to_owned(),
        step,
        model: Row { action: model.action.clone(), entries: model.entries.clone(), mailboxes: model.mailboxes.clone() },
        actual,
      }));
    }
  }
  Ok(())
}

fn parse_runs(json: &str) -> BTreeMap<String, Vec<Row>> {
  let runs: BTreeMap<String, Vec<Row>> = serde_json::from_str(json).expect("valid traces json");
  assert!(!runs.is_empty(), "missing runs");
  runs
}

#[test]
fn typed_props_all_mailboxes_replays_selected_runs() {
  let runs = parse_runs(include_str!("typed_props_all_mailboxes_traces.json"));
  for (run, rows) in &runs {
    if let Err(err) = replay_run(run, rows) {
      panic!(
        "run {} failed at step {} ({}):\n  model:  {:?}\n  actual: {:?}",
        err.run, err.step, err.model.action, err.model, err.actual
      );
    }
  }
}

#[test]
fn typed_props_all_mailboxes_rejects_reversed() {
  let runs = parse_runs(include_str!("typed_props_all_mailboxes_reversed_traces.json"));
  let rows = runs.get("interleavedRepeatedMailboxesTest").expect("interleavedRepeatedMailboxesTest run");
  let d = replay_run("interleavedRepeatedMailboxesTest", rows).unwrap_err();
  assert_eq!(d.run, "interleavedRepeatedMailboxesTest");
  assert_eq!(d.step, 4);
  assert_eq!(d.model.action, "withMailboxFromConfig");
  assert_eq!(d.model.entries, d.actual.entries);
  assert_eq!(d.model.mailboxes, vec!["m_b16", "m_cfg"]);
  assert_eq!(d.actual.mailboxes, vec!["m_cfg", "m_b16"]);
}

#[test]
fn typed_props_all_mailboxes_rejects_deduped() {
  let runs = parse_runs(include_str!("typed_props_all_mailboxes_deduped_traces.json"));

  let interleaved = runs.get("interleavedRepeatedMailboxesTest").expect("interleavedRepeatedMailboxesTest run");
  let d_interleaved = replay_run("interleavedRepeatedMailboxesTest", interleaved).unwrap_err();
  assert_eq!(d_interleaved.run, "interleavedRepeatedMailboxesTest");
  assert_eq!(d_interleaved.step, 5);
  assert_eq!(d_interleaved.model.action, "withMailboxBounded16");
  assert_eq!(d_interleaved.model.entries, d_interleaved.actual.entries);
  assert_eq!(d_interleaved.model.mailboxes, vec!["m_b16", "m_cfg"]);
  assert_eq!(d_interleaved.actual.mailboxes, vec!["m_b16", "m_cfg", "m_b16"]);

  let consecutive = runs.get("consecutiveDuplicateMailboxesTest").expect("consecutiveDuplicateMailboxesTest run");
  let d_consecutive = replay_run("consecutiveDuplicateMailboxesTest", consecutive).unwrap_err();
  assert_eq!(d_consecutive.run, "consecutiveDuplicateMailboxesTest");
  assert_eq!(d_consecutive.step, 2);
  assert_eq!(d_consecutive.model.action, "withMailboxBounded16");
  assert_eq!(d_consecutive.model.entries, d_consecutive.actual.entries);
  assert_eq!(d_consecutive.model.mailboxes, vec!["m_b16"]);
  assert_eq!(d_consecutive.actual.mailboxes, vec!["m_b16", "m_b16"]);
}
