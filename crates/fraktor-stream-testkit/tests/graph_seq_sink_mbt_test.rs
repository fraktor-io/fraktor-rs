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

//! Replay independent materializations of a collecting sink and its clone.

use std::{collections::BTreeMap, sync::Arc};

use fraktor_stream_kernel::kernel::{error::StreamError, graph_ops::GraphDsl, stage::MaterializationEnv};
use fraktor_stream_testkit::testkit::graph::harness::GraphSeqResult;
use fraktor_stream_testkit::testkit::graph::{
  GraphInterpreterSpecKit, GraphSeqSink, GraphSourceProbe, InterpreterTestEvent,
};
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Snapshot {
  elements: Vec<i32>,
  terminal: String,
  pulls: usize,
  completed: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
  action: String,
  original: Snapshot,
  cloned: Snapshot,
}

struct Stream {
  kit: GraphInterpreterSpecKit,
  source: usize,
  result: GraphSeqResult<i32>,
  pulls: usize,
}

impl Stream {
  fn materialize(sink: GraphSeqSink<i32>) -> Self {
    let events = Default::default();
    let mut graph = GraphDsl::new();
    let source = graph.add(GraphSourceProbe::<i32>::new("input", Arc::clone(&events)));
    let (inlet, mat) = graph.add_mat(sink);
    graph.connect(source, inlet).unwrap();
    let (interpreter, result) = graph.build(mat).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
    let kit = GraphInterpreterSpecKit::from_interpreter(interpreter, events);
    Self { kit, source: source.stage(), result, pulls: 0 }
  }

  fn observe(&mut self) -> Snapshot {
    for event in self.kit.last_events() {
      assert_eq!(event, InterpreterTestEvent::RequestOne("input".into()));
      self.pulls += 1;
    }
    let terminal = match self.result.terminal() {
      | None => "open".into(),
      | Some(Ok(())) => "success".into(),
      | Some(Err(message)) => format!("failure:{message}"),
    };
    Snapshot {
      elements: self.result.elements(),
      terminal,
      pulls: self.pulls,
      completed: self.kit.interpreter().is_completed(),
    }
  }
}

#[derive(Debug)]
struct Divergence {
  run: String,
  step: usize,
  action: String,
  actual: Snapshot,
  expected: Snapshot,
}

fn replay(json: &str) -> Result<(), Box<Divergence>> {
  let runs: BTreeMap<String, Vec<Row>> = serde_json::from_str(json).unwrap();
  assert!(!runs.is_empty());
  for (run, rows) in runs {
    assert_eq!(rows.first().unwrap().action, "init");
    let sink = GraphSeqSink::new();
    let mut original = Stream::materialize(sink);
    let clone_sink = <GraphSeqSink<i32> as Clone>::clone;
    let mut cloned = Stream::materialize(clone_sink(&sink));
    for (step, row) in rows.into_iter().enumerate() {
      match row.action.as_str() {
        | "init" | "drain" => {
          original.kit.step_all();
          cloned.kit.step_all();
        },
        | "pushOriginal(7)" => original.kit.push_upstream(original.source, 7_i32, 100),
        | "pushOriginal(2)" => original.kit.push_upstream(original.source, 2_i32, 100),
        | "pushClone(9)" => cloned.kit.push_upstream(cloned.source, 9_i32, 100),
        | "finishOriginal" => original.kit.complete_upstream(original.source, 100),
        | "failClone" => cloned.kit.fail_upstream(cloned.source, StreamError::from_message("boom"), 100),
        | other => panic!("unknown action {other}"),
      }
      for (actual, expected) in [(original.observe(), row.original), (cloned.observe(), row.cloned)] {
        if actual != expected {
          return Err(Box::new(Divergence { run, step, action: row.action, actual, expected }));
        }
      }
    }
  }
  Ok(())
}

#[test]
fn replay_graph_seq_sink() {
  replay(include_str!("graph_seq_sink_traces.json")).unwrap();
}

#[test]
fn reject_graph_seq_sink_mutants() {
  let diff = replay(include_str!("graph_seq_sink_reordered_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.action.as_str()), ("interleavedTest", 3, "pushOriginal(2)"));
  assert_eq!(diff.actual.elements, [7, 2]);
  assert_eq!(diff.expected.elements, [2, 7]);

  let diff = replay(include_str!("graph_seq_sink_shared_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.action.as_str()), ("interleavedTest", 2, "pushClone(9)"));
  assert_eq!(diff.actual.elements, [9]);
  assert_eq!(diff.expected.elements, [7, 9]);

  let diff = replay(include_str!("graph_seq_sink_lost_failure_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.action.as_str()), ("emptyTest", 2, "failClone"));
  assert_eq!(diff.actual.terminal, "failure:boom");
  assert_eq!(diff.expected.terminal, "success");
}
