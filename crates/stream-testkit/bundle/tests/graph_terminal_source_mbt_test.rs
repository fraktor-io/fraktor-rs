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

//! Replay TestPublisher terminal timing through a materialized source and sink probe.

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{error::StreamError, graph_ops::GraphDsl, stage::MaterializationEnv};
use fraktor_stream_testkit::testkit::graph::harness::GraphTerminalSource;
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, GraphSinkProbe, InterpreterTestEvent};
use serde::Deserialize;

#[derive(Deserialize, Debug, PartialEq, Eq)]
struct Observation {
  closed: bool,
  events: Vec<String>,
}

#[derive(Deserialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Row {
  action: String,
  eager_empty: Observation,
  eager_error: Observation,
  lazy_empty: Observation,
  lazy_error: Observation,
}

struct Graph {
  kit: GraphInterpreterSpecKit,
  sink: usize,
}

impl Graph {
  fn new(source: GraphTerminalSource<i32>) -> Self {
    let events = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
    let mut builder = GraphDsl::new();
    let outlet = builder.add(source);
    let inlet = builder.add(GraphSinkProbe::new("out", events.clone()));
    builder.connect(outlet, inlet).unwrap();
    let (interpreter, _) = builder.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
    Self { kit: GraphInterpreterSpecKit::from_uninitialized_interpreter(interpreter, events), sink: inlet.stage() }
  }

  fn advance(&mut self, action: &str) -> Observation {
    match action {
      | "init" | "prematureInit" | "duplicateInit" => self.kit.init(),
      | "drain" => {},
      | "pull" | "wrongErrorPull" => self.kit.request_downstream(self.sink, 100),
      | "cancel" | "noisyCancel" => self.kit.cancel_downstream(self.sink, None, 100),
      | _ => panic!("unknown action {action}"),
    }
    self.kit.step_all();
    let log = self.kit.event_log();
    let events = log
      .lock()
      .unwrap()
      .iter()
      .map(|event| match event {
        | InterpreterTestEvent::OnComplete(label) if label == "out" => String::from("complete"),
        | InterpreterTestEvent::OnError(label, error) if label == "out" => format!("error:{error}"),
        | other => panic!("unexpected event {other:?}"),
      })
      .collect();
    Observation { closed: self.kit.interpreter().is_completed(), events }
  }
}

#[derive(Debug)]
struct Divergence {
  run: String,
  step: usize,
  expected: Row,
  actual: Row,
}

fn replay(json: &str) -> Result<(), Box<Divergence>> {
  let runs: BTreeMap<String, Vec<Row>> = serde_json::from_str(json).unwrap();
  assert!(!runs.is_empty());
  for (run, rows) in runs {
    assert!(!rows.is_empty());
    let mut eager_empty = Graph::new(GraphTerminalSource::completed(false));
    let mut eager_error = Graph::new(GraphTerminalSource::failed(StreamError::from_message("early"), false));
    let mut lazy_empty = Graph::new(GraphTerminalSource::completed(true));
    let mut lazy_error = Graph::new(GraphTerminalSource::failed(StreamError::from_message("late"), true));
    for (step, expected) in rows.into_iter().enumerate() {
      let action = expected.action.as_str();
      let eager_action = if step == 0 { "init" } else { "drain" };
      let actual = Row {
        action: action.to_owned(),
        eager_empty: eager_empty.advance(eager_action),
        eager_error: eager_error.advance(eager_action),
        lazy_empty: lazy_empty.advance(action),
        lazy_error: lazy_error.advance(action),
      };
      if actual != expected {
        return Err(Box::new(Divergence { run, step, expected, actual }));
      }
    }
  }
  Ok(())
}

#[test]
fn terminal_sources_replay() {
  replay(include_str!("graph_terminal_source_traces.json")).unwrap();
}

#[test]
fn rejects_premature() {
  let diff = replay(include_str!("graph_terminal_source_premature_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.expected.action.as_str()), ("prematureTest", 0, "prematureInit"));
  assert_eq!(diff.actual.lazy_error, Observation { closed: false, events: vec![] });
  assert_eq!(diff.expected.lazy_error, Observation { closed: true, events: vec!["error:late".into()] });
}

#[test]
fn rejects_wrong_error() {
  let diff = replay(include_str!("graph_terminal_source_wrong_error_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.expected.action.as_str()), ("wrongErrorTest", 2, "wrongErrorPull"));
  assert_eq!(diff.actual.lazy_error.events, ["error:late"]);
  assert_eq!(diff.expected.lazy_error.events, ["error:early"]);
}

#[test]
fn rejects_duplicate() {
  let diff = replay(include_str!("graph_terminal_source_duplicate_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.expected.action.as_str()), ("duplicateTest", 0, "duplicateInit"));
  assert_eq!(diff.actual.eager_empty.events, ["complete"]);
  assert_eq!(diff.expected.eager_empty.events, ["complete", "complete"]);
}

#[test]
fn rejects_noisy_cancel() {
  let diff = replay(include_str!("graph_terminal_source_noisy_cancel_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.expected.action.as_str()), ("noisyCancelTest", 1, "noisyCancel"));
  assert_eq!(diff.actual.lazy_empty, Observation { closed: true, events: vec![] });
  assert_eq!(diff.expected.lazy_empty, Observation { closed: true, events: vec!["complete".into()] });
}
