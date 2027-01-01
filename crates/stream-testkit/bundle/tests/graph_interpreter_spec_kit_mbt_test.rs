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

//! 1:1 MBT replay of `crates/stream-testkit/bundle/specs/interface/graph_interpreter_spec_kit_contract.qnt` against
//! materialized graph probes and [`GraphInterpreterSpecKit::one_bounded`] (`GraphInterpreterSpecKit.scala`).

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{GraphDsl, GraphStage},
  stage::MaterializationEnv,
};
use fraktor_stream_testkit::testkit::graph::{
  GraphInterpreterSpecKit, GraphSinkProbe, GraphSourceProbe, InterpreterTestEvent,
};
use serde::Deserialize;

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
  #[serde(flatten)]
  state: State,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct State {
  events: Vec<Event>,
  pulled: bool,
  upstream: String,
  downstream: String,
}

#[derive(Debug)]
struct Divergence {
  run: String,
  step: usize,
  action: String,
  actual: State,
  expected: State,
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
    | InterpreterTestEvent::OnError(label, failure) if failure.same_instance(error) => event("OnError", label, 0),
    | InterpreterTestEvent::OnError(label, _) => event("OnErrorOther", label, 0),
    | InterpreterTestEvent::Cancel(label, None) => event("Cancel", label, 0),
    | InterpreterTestEvent::Cancel(label, Some(_)) => event("CancelWithCause", label, 0),
    | InterpreterTestEvent::PreStart(label) => event("PreStart", label, 0),
    | InterpreterTestEvent::PostStop(label) => event("PostStop", label, 0),
  }
}

fn graph_probes() -> GraphInterpreterSpecKit {
  let log = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut graph = GraphDsl::new();
  // Leave connection zero idle to detect a sink bound to the wrong connection.
  for (source, sink) in [("idle-source", "idle-sink"), ("upstream", "downstream")] {
    let out = graph.add(GraphSourceProbe::<i32>::new(source, log.clone()));
    let probe = GraphSinkProbe::<i32>::new(sink, log.clone());
    assert_eq!((probe.inlet_count(), probe.outlet_count()), (1, 0));
    let inlet = graph.add(probe);
    assert_eq!((inlet.stage(), inlet.port()), (out.stage() + 1, 0));
    graph.connect(out, inlet).expect("wire probes");
  }
  let closed = graph.build_closed().expect("closed probe pairs");
  let (interpreter, _) = closed.materialize(&MaterializationEnv::empty()).expect("materialize probes");
  assert_eq!(interpreter.stage(1).label(), "idle-sink");
  assert_eq!(interpreter.stage(3).label(), "downstream");
  GraphInterpreterSpecKit::from_interpreter(interpreter, log)
}

fn drive(kit: &mut GraphInterpreterSpecKit, upstream: usize, action: &str, error: &StreamError) {
  let downstream = upstream + 1;
  match action.split_once('(') {
    | None if action == "init" => {},
    | None if action == "requestDownstream" => kit.request_downstream(downstream, EVENT_LIMIT),
    | None if action == "completeUpstream" => kit.complete_upstream(upstream, EVENT_LIMIT),
    | None if action == "failUpstream" => kit.fail_upstream(upstream, error.clone(), EVENT_LIMIT),
    | None if action == "cancelDownstream" => kit.cancel_downstream(downstream, None, EVENT_LIMIT),
    | Some(("pushUpstream", value)) => {
      let value: i32 = value.trim_end_matches(')').parse().expect("pushUpstream argument");
      kit.push_upstream(upstream, value, EVENT_LIMIT);
    },
    | _ => panic!("unknown action {}", action),
  }
}

fn snapshot(kit: &mut GraphInterpreterSpecKit, connection: usize, error: &StreamError) -> State {
  let events: Vec<_> = kit.last_events().into_iter().map(|recorded| observe(recorded, error)).collect();
  let port = kit.interpreter().port_state(connection);
  let cancelled = events.iter().any(|event| event.kind == "Cancel");
  let upstream = if port.in_failed {
    "failed"
  } else if port.out_closed && !cancelled {
    "completed"
  } else {
    "open"
  };
  let downstream = if port.in_closed && cancelled { "cancelled" } else { "open" };
  let pulled = !port.in_closed && port.push_out().is_ok();
  State { events, pulled, upstream: upstream.into(), downstream: downstream.into() }
}

fn replay(json: &str) -> Result<(), Box<Divergence>> {
  let runs: BTreeMap<String, Vec<Row>> = serde_json::from_str(json).expect("decode traces");
  assert!(!runs.is_empty(), "missing probe runs");
  let error = StreamError::from_message("boom");
  for (name, rows) in runs {
    let mut graph = graph_probes();
    let mut bounded = GraphInterpreterSpecKit::one_bounded::<i32>(Vec::new());
    for (step, row) in rows.into_iter().enumerate() {
      for (kit, connection) in [(&mut graph, 1), (&mut bounded, 0)] {
        drive(kit, connection * 2, &row.action, &error);
        let actual = snapshot(kit, connection, &error);
        if actual != row.state {
          return Err(Box::new(Divergence { run: name, step, action: row.action, actual, expected: row.state }));
        }
        kit.step_all();
        assert_eq!(*kit.last_events(), Vec::new(), "{name} step {step} emitted extra events");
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
  assert_eq!(diff.actual.events, vec![event("RequestOne", String::from("upstream"), 0)]);
  assert_eq!(diff.expected.events, Vec::new());
}

#[test]
fn rejects_complete_as_error() {
  let diff = replay(include_str!("graph_interpreter_spec_kit_complete_as_error_traces.json")).unwrap_err();
  assert_eq!(
    (diff.run.as_str(), diff.step, diff.action.as_str()),
    ("completeWithoutDemandTest", 1, "completeUpstream")
  );
  assert_eq!(diff.actual.events, vec![event("OnComplete", String::from("downstream"), 0)]);
  assert_eq!(diff.expected.events, vec![event("OnError", String::from("downstream"), 0)]);
}

#[test]
fn rejects_cancel_downstream_label() {
  let diff = replay(include_str!("graph_interpreter_spec_kit_cancel_downstream_label_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.action.as_str()), ("cancelWhilePulledTest", 2, "cancelDownstream"));
  assert_eq!(diff.actual.events, vec![event("Cancel", String::from("upstream"), 0)]);
  assert_eq!(diff.expected.events, vec![event("Cancel", String::from("downstream"), 0)]);
}

#[test]
fn rejects_failure_as_completion() {
  let diff = replay(include_str!("graph_interpreter_spec_kit_failure_as_completion_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.action.as_str()), ("failWhilePulledTest", 2, "failUpstream"));
  assert_eq!(diff.actual.events, diff.expected.events);
  assert_eq!(diff.actual.upstream, "failed");
  assert_eq!(diff.expected.upstream, "completed");
}
