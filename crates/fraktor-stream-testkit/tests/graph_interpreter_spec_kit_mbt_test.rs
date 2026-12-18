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

//! 1:1 MBT replay of `crates/fraktor-stream-testkit/specs/graph_interpreter_spec_kit.qnt` against
//! the boundary probes of [`GraphInterpreterSpecKit::one_bounded`] (`GraphInterpreterSpecKit.scala`).

use std::collections::BTreeMap;

use fraktor_stream_kernel::kernel::error::StreamError;
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};
use serde::Deserialize;

const UPSTREAM: usize = 0;
const DOWNSTREAM: usize = 1;
const EVENT_LIMIT: usize = 100;

#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
struct Event {
  kind: String,
  label: String,
  value: i32,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  events: Vec<Event>,
}

#[derive(Debug)]
struct Divergence {
  run: String,
  step: usize,
  action: String,
  actual: Vec<Event>,
  expected: Vec<Event>,
}

fn event(kind: &str, label: String, value: i32) -> Event {
  Event { kind: String::from(kind), label, value }
}

/// The model's view of one recorded event. An error or a cancellation cause other than the one the
/// replay injects is not a model event, so it is kept under its own kind and diverges.
fn observe(recorded: InterpreterTestEvent, error: &StreamError) -> Event {
  match recorded {
    | InterpreterTestEvent::RequestOne(label) => event("RequestOne", label, 0),
    | InterpreterTestEvent::OnNext(label, value) => event("OnNext", label, value.parse().expect("an i32 element")),
    | InterpreterTestEvent::OnComplete(label) => event("OnComplete", label, 0),
    | InterpreterTestEvent::OnError(label, message) if message == error.to_string() => event("OnError", label, 0),
    | InterpreterTestEvent::OnError(label, _) => event("OnErrorOther", label, 0),
    | InterpreterTestEvent::Cancel(label, None) => event("Cancel", label, 0),
    | InterpreterTestEvent::Cancel(label, Some(_)) => event("CancelWithCause", label, 0),
    | InterpreterTestEvent::PreStart(label) => event("PreStart", label, 0),
    | InterpreterTestEvent::PostStop(label) => event("PostStop", label, 0),
  }
}

fn replay(json: &str) -> Result<(), Box<Divergence>> {
  let runs: BTreeMap<String, Vec<Row>> = serde_json::from_str(json).expect("decode traces");
  assert!(!runs.is_empty());
  let error = StreamError::from_message("boom");
  for (name, rows) in runs {
    let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(Vec::new());
    for (step, row) in rows.into_iter().enumerate() {
      match row.action.split_once('(') {
        | None if row.action == "init" => {},
        | None if row.action == "requestDownstream" => kit.request_downstream(DOWNSTREAM, EVENT_LIMIT),
        | None if row.action == "completeUpstream" => kit.complete_upstream(UPSTREAM, EVENT_LIMIT),
        | None if row.action == "failUpstream" => kit.fail_upstream(UPSTREAM, error.clone(), EVENT_LIMIT),
        | None if row.action == "cancelDownstream" => kit.cancel_downstream(DOWNSTREAM, None, EVENT_LIMIT),
        | Some(("pushUpstream", value)) => {
          let value: i32 = value.trim_end_matches(')').parse().expect("pushUpstream argument");
          kit.push_upstream(UPSTREAM, value, EVENT_LIMIT);
        },
        | _ => panic!("unknown action {}", row.action),
      }
      let actual: Vec<Event> = kit.last_events().into_iter().map(|recorded| observe(recorded, &error)).collect();
      if actual != row.events {
        return Err(Box::new(Divergence { run: name, step, action: row.action, actual, expected: row.events }));
      }
    }
  }
  Ok(())
}

#[test]
fn graph_interpreter_spec_kit_runs_replay() {
  replay(include_str!("graph_interpreter_spec_kit_traces.json")).unwrap();
}

#[test]
fn rejects_silent_request() {
  let diff = replay(include_str!("graph_interpreter_spec_kit_silent_request_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.action.as_str()), ("pushThenCompleteTest", 1, "requestDownstream"));
  assert_eq!(diff.actual, vec![event("RequestOne", String::from("upstream"), 0)]);
  assert_eq!(diff.expected, Vec::new());
}

#[test]
fn rejects_complete_as_error() {
  let diff = replay(include_str!("graph_interpreter_spec_kit_complete_as_error_traces.json")).unwrap_err();
  assert_eq!(
    (diff.run.as_str(), diff.step, diff.action.as_str()),
    ("completeWithoutDemandTest", 1, "completeUpstream")
  );
  assert_eq!(diff.actual, vec![event("OnComplete", String::from("downstream"), 0)]);
  assert_eq!(diff.expected, vec![event("OnError", String::from("downstream"), 0)]);
}

#[test]
fn rejects_cancel_downstream_label() {
  let diff = replay(include_str!("graph_interpreter_spec_kit_cancel_downstream_label_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.action.as_str()), ("cancelWhilePulledTest", 2, "cancelDownstream"));
  assert_eq!(diff.actual, vec![event("Cancel", String::from("upstream"), 0)]);
  assert_eq!(diff.expected, vec![event("Cancel", String::from("downstream"), 0)]);
}
