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

//! 1:1 replay of `crates/stream/kernel/specs/interface/connection_snapshot_contract.qnt`
//! against `GraphInterpreter::to_snapshot`. Each spec action is one call of
//! the port API on a two-stage interpreter, and after each the test compares
//! the port phase, both closed sides, and the `ConnectionSnapshotState` the
//! snapshot shows for the connection. The negative control replays each
//! broken snapshot of the spec, which the interpreter rejects at the step
//! where it changes what the snapshot shows.

extern crate fraktor_actor;

use std::collections::BTreeMap;

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, ConnectionSnapshotState, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_kernel_domain::port::PortPhase;
use serde::Deserialize;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct View {
  phase: String,
  in_closed: bool,
  out_closed: bool,
  snapshot: String,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  view: View,
}

struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Downstream;

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<i32>(IN).map(|_| ())
  }
}

struct Graph {
  interpreter: GraphInterpreter,
}

impl Graph {
  fn new() -> Self {
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream));
    let mut downstream = StageLogic::new(vec![0], vec![]);
    downstream.set_in_handler(0, Box::new(Downstream));
    let mut interpreter =
      GraphInterpreter::new(vec![upstream, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    interpreter.init();
    Self { interpreter }
  }

  fn step(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "pullIn" => {
        self.interpreter.with_stage_context(1, |cx| cx.pull(IN)).expect("active").expect("pull");
      },
      | "pushOut" => {
        self.interpreter.with_stage_context(0, |cx| cx.push(OUT, 42_i32)).expect("active").expect("push");
      },
      | "deliverPull" | "deliverPush" => {
        self.interpreter.execute(1);
      },
      | "completeOut" => {
        self.interpreter.with_stage_context(0, |cx| cx.complete(OUT)).expect("active");
      },
      | "cancelIn" => {
        self.interpreter.with_stage_context(1, |cx| cx.cancel(IN, None)).expect("active");
      },
      | other => panic!("unexpected Quint action {other}"),
    }
  }

  fn view(&self) -> View {
    let port = self.interpreter.port_state(0);
    let phase = match port.phase {
      | PortPhase::InReady => "InReady",
      | PortPhase::Pulling => "Pulling",
      | PortPhase::OutReady => "OutReady",
      | PortPhase::Pushing => "Pushing",
    };
    let (_, _, shown) = &self.interpreter.to_snapshot().connections[0];
    let snapshot = match shown {
      | ConnectionSnapshotState::ShouldPull => "ShouldPull",
      | ConnectionSnapshotState::ShouldPush => "ShouldPush",
      | ConnectionSnapshotState::Closed => "Closed",
    };
    View {
      phase: String::from(phase),
      in_closed: port.in_closed,
      out_closed: port.out_closed,
      snapshot: String::from(snapshot),
    }
  }
}

/// Where a replay departs from the interpreter: the step, its action, what
/// the run expects, and what the interpreter shows.
type Departure = (usize, String, View, View);

fn replay(rows: &[Row]) -> Result<(), Box<Departure>> {
  let mut graph = Graph::new();
  for (index, row) in rows.iter().enumerate() {
    graph.step(&row.action);
    let shown = graph.view();
    if shown != row.view {
      return Err(Box::new((index, row.action.clone(), row.view.clone(), shown)));
    }
  }
  Ok(())
}

fn runs(json: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(json).expect("decode the connection snapshot traces")
}

fn view(phase: &str, in_closed: bool, out_closed: bool, snapshot: &str) -> View {
  View { phase: String::from(phase), in_closed, out_closed, snapshot: String::from(snapshot) }
}

#[test]
fn connection_snapshot_replays_the_runs() {
  let runs = runs(include_str!("connection_snapshot_traces.json"));
  assert_eq!(runs.len(), 3, "the fixture holds every positive run");
  for (name, rows) in &runs {
    if let Err(departure) = replay(rows) {
      let (step, action, expected, shown) = *departure;
      panic!("{name} departs at step {step} ({action}): expected {expected:?}, the interpreter shows {shown:?}");
    }
  }
}

#[test]
fn connection_snapshot_rejects_each_broken_snapshot() {
  let expected = [
    (
      include_str!("connection_snapshot_BugClosedShowsPhase_traces.json"),
      "cancelWhilePullingTest",
      (2, "cancelIn", view("Pulling", true, false, "ShouldPush"), view("Pulling", true, false, "Closed")),
    ),
    (
      include_str!("connection_snapshot_BugPushingShouldPush_traces.json"),
      "completeWhilePushingTest",
      (3, "pushOut", view("Pushing", false, false, "ShouldPush"), view("Pushing", false, false, "ShouldPull")),
    ),
    (
      include_str!("connection_snapshot_BugPullingShouldPull_traces.json"),
      "pullPushThenCompleteTest",
      (1, "pullIn", view("Pulling", false, false, "ShouldPull"), view("Pulling", false, false, "ShouldPush")),
    ),
  ];
  for (json, run, (step, action, wanted, shown)) in expected {
    let runs = runs(json);
    assert_eq!(runs.keys().collect::<Vec<_>>(), vec![run], "the fixture holds the run");
    let departure = replay(&runs[run]).expect_err("the interpreter rejects the broken snapshot");
    assert_eq!(*departure, (step, String::from(action), wanted, shown), "{run}");
  }
}
