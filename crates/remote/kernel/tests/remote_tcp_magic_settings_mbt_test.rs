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

//! 1:1 MBT replay of `crates/remote/kernel/specs/interface/remote_tcp_magic_settings_contract.qnt` against
//! `ArterySettings::from_tcp_magic_strings`, which validates through
//! `AdvancedSettings::from_tcp_magic_strings`.

extern crate fraktor_remote_testkit;

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use std::panic::catch_unwind;

use fraktor_remote_kernel::kernel::artery::artery_settings::ArterySettings;
use serde::Deserialize;
use serde_json::{json, Value};
use support::{call, load, mismatch};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct State {
  settings: Vec<String>,
  outcome: Value,
}

fn unit(tag: &str) -> Value {
  json!({ "tag": tag, "value": { "#tup": [] } })
}

fn build(settings: &[String]) -> Value {
  let values: Vec<&str> = settings.iter().map(String::as_str).collect();
  match catch_unwind(|| ArterySettings::from_tcp_magic_strings(&values)) {
    | Ok(settings) => {
      let advanced = settings.advanced();
      let magics: Vec<String> = advanced
        .tcp_magic_values()
        .iter()
        .map(|magic| String::from_utf8(magic.bytes().to_vec()).expect("the replayed magics are UTF-8"))
        .collect();
      assert_eq!(advanced.tcp_magic(), advanced.tcp_magic_values()[0], "the outbound magic is the first accepted one");
      json!({ "tag": "Accepted", "value": magics })
    },
    | Err(payload) => {
      let message = payload
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_else(|| (*payload.downcast_ref::<&str>().expect("the rejection is a panic message")).to_string());
      if message == "tcp-magic must not be empty" {
        return unit("EmptyRejected");
      }
      let setting = message
        .strip_prefix("tcp-magic value [")
        .and_then(|rest| rest.split_once("] must produce at least 4 UTF-8 bytes, but produced ["))
        .map(|(setting, produced)| {
          assert_eq!(produced, format!("{}] bytes", setting.len()), "{message}");
          setting
        })
        .unwrap_or_else(|| panic!("unexpected rejection: {message}"));
      json!({ "tag": "TooShort", "value": setting })
    },
  }
}

struct Harness {
  settings: Vec<String>,
  outcome: Value,
}

impl Harness {
  fn new() -> Self {
    Self { settings: Vec::new(), outcome: unit("Pending") }
  }

  fn apply(&mut self, action: &str) -> State {
    let (name, args) = call(action);
    match name {
      | "init" => *self = Self::new(),
      | "add" => self.settings.push(serde_json::from_str(args[0]).expect("a quoted setting")),
      | "build" | "buildWith" => self.outcome = build(&self.settings),
      | other => panic!("unexpected Quint action {other}"),
    }
    State { settings: self.settings.clone(), outcome: self.outcome.clone() }
  }
}

#[test]
fn tcp_magic_settings_replay() {
  for (run, rows) in load::<State>(include_str!("remote_tcp_magic_settings_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn tcp_magic_settings_reject_mutants() {
  let traces = load::<State>(include_str!("remote_tcp_magic_settings_keep_duplicates_traces.json"));
  let mut harness = Harness::new();
  let diff =
    mismatch(&traces["bugKeepDuplicatesTest"], |action| harness.apply(action)).expect("a kept duplicate diverges");
  assert_eq!((diff.step, diff.action.as_str()), (4, "buildWith(false, true, true)"));
  assert_eq!(diff.actual.outcome, json!({ "tag": "Accepted", "value": ["PEKK", "AKKA"] }));
  assert_eq!(diff.expected.outcome, json!({ "tag": "Accepted", "value": ["PEKK", "AKKA", "PEKK"] }));

  let traces = load::<State>(include_str!("remote_tcp_magic_settings_accept_short_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["bugAcceptShortTest"], |action| harness.apply(action))
    .expect("an accepted short setting diverges");
  assert_eq!((diff.step, diff.action.as_str()), (3, "buildWith(true, false, true)"));
  assert_eq!(diff.actual.outcome, json!({ "tag": "TooShort", "value": "PEK" }));
  assert_eq!(diff.expected.outcome, json!({ "tag": "Accepted", "value": ["PEKK", "PEK"] }));

  let traces = load::<State>(include_str!("remote_tcp_magic_settings_swap_order_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["bugSwapOrderTest"], |action| harness.apply(action)).expect("a swapped order diverges");
  assert_eq!((diff.step, diff.action.as_str()), (4, "buildWith(true, true, false)"));
  assert_eq!(diff.actual.outcome, json!({ "tag": "Accepted", "value": ["AKKA", "ÄÖ", "PEKK"] }));
  assert_eq!(diff.expected.outcome, json!({ "tag": "Accepted", "value": ["AKKA", "PEKK", "ÄÖ"] }));
}
