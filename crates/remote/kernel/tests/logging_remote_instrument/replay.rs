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

//! Replay of `specs/interface/logging_remote_instrument_contract.qnt` on the encoder of a connection. The
//! model counts in units of 100 bytes.

use std::any::type_name;

use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{LoggedConnection, Number, Text};
use crate::support::{drive, is_cache_mode, replay_cached, Picks, Replayed};

const UNIT: usize = 100;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Class {
  Text,
  Number,
}

#[derive(Default)]
struct Walk {
  connection: Option<LoggedConnection>,
  /// What the log told of the last message.
  told: Vec<String>,
}

impl Walk {
  fn send(&mut self, class: Class, units: usize) {
    let connection = self.connection.as_mut().expect("the walk has started");
    self.told = match class {
      | Class::Text => connection.send(Text, units * UNIT),
      | Class::Number => connection.send(Number, units * UNIT),
    };
  }
}

/// The entry of the model for a logged line: its variant, and the class and the size that the line names.
fn entry(line: &str) -> Value {
  let (variant, named) = if let Some((_, named)) = line.split_once(": New maximum payload size for [") {
    ("NewMaximumPayloadSize", named)
  } else {
    ("PayloadSize", line.split_once(": Payload size for [").expect("a line of the instrument").1)
  };
  let (class, rest) = named.split_once("] is [").expect("a class");
  let (bytes, _) = rest.split_once("] bytes. Sent to ").expect("a size");
  let class = match class {
    | name if name == type_name::<Text>() => "Text",
    | name if name == type_name::<Number>() => "Number",
    | other => panic!("no message has the class {other}"),
  };
  let bytes = bytes.parse::<usize>().expect("a number") / UNIT;
  json!({ "tag": variant, "value": { "class": unit(class), "bytes": bytes } })
}

fn unit(variant: &str) -> Value {
  json!({ "tag": variant, "value": null })
}

impl Replayed for Walk {
  /// A mutant changes what the walk expects. The code gets the message that the mutant is about.
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => {
        *self = Self { connection: Some(LoggedConnection::in_default_system(Some(10 * UNIT))), told: Vec::new() }
      },
      | "send" => self.send(picks.get("class"), picks.get("bytes")),
      | "mutantLogsBelowThreshold" => self.send(Class::Text, 9),
      | "mutantLogsAtMaximum" => self.send(Class::Text, 11),
      | "mutantMixesClasses" => self.send(Class::Number, 10),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    let entry = match self.told.as_slice() {
      | [] => unit("Silent"),
      | [line] => entry(line),
      | lines => panic!("one message is logged once: {lines:?}"),
    };
    json!({ "state": { "entry": entry } })
  }
}

fn config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("logging_remote_instrument {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/logging_remote_instrument_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(10),
      max_steps: Some(12),
      seed: "0x3248".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn logging_remote_instrument_matches_quint_spec() {
  let (driver, log) = drive("step", Walk::default());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "logging_remote_instrument_contract/step")
  } else {
    run_test(driver, config("step"))
  };
  assert_eq!(log.assert_followed(outcome), ["init", "send"].map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the message the rule is about, and the test
/// names the entry on both sides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn logging_remote_instrument_rejects_each_mutant() {
  let told = |variant: &str, bytes: usize| json!({ "state": { "entry": { "tag": variant, "value": { "class": unit("Text"), "bytes": bytes } } } });
  let silent = json!({ "state": { "entry": unit("Silent") } });
  let first_number =
    json!({ "state": { "entry": { "tag": "PayloadSize", "value": { "class": unit("Number"), "bytes": 10 } } } });
  for (action, expected, observed) in [
    ("mutantLogsBelowThreshold", told("PayloadSize", 9), silent.clone()),
    ("mutantLogsAtMaximum", told("NewMaximumPayloadSize", 11), silent.clone()),
    ("mutantMixesClasses", silent, first_number),
  ] {
    let step = format!("{action}Step");
    let (driver, log) = drive(&step, Walk::default());
    let outcome = if is_cache_mode() {
      replay_cached(driver, &format!("logging_remote_instrument_contract/{step}"))
    } else {
      run_test(driver, config(&step))
    };
    log.assert_rejected(outcome, &[action], &["state.entry"]);
    let (at, model, code) = log.first_mismatch.take().expect("a mismatch");
    assert_eq!((at.as_str(), &model["state"]["entry"]), (action, &expected["state"]["entry"]));
    assert_eq!(code, observed, "`{action}`");
  }
}
