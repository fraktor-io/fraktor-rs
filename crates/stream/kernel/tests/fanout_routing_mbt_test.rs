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

//! 1:1 replay of `specs/interface/fanout_routing_contract.qnt` on the real `Broadcast`, `Balance`, and `Partition`
//! stages wired by `GraphDsl` (#1891).
//!
//! Each Quint action becomes the port signal that causes it (a downstream pull, cancel, or an
//! upstream push), and every step compares the spec state with the interpreter's port states.
//! Once the stage has stopped (`stageState != 0`) only `stageState` and `inPulled` are compared:
//! the spec leaves the closed ports untouched while the runtime closes them all.

extern crate fraktor_actor;

use std::{collections::BTreeMap, fmt};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{
    junction::{Balance, Broadcast, Partition, WireTap},
    GraphDsl, GraphStage,
  },
  interpreter::GraphInterpreter,
  shape::{Inlet, InletId, Outlet, OutletId, UniformFanOutShape},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_kernel_domain::port::{PortPhase, PortState};
use serde::Deserialize;

const LIMIT: usize = 1_000;
const SOURCE: usize = 0;
const SINK0: usize = 2;
const SINK1: usize = 3;
const OUT_OF_BOUNDS: i64 = 5;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  out0_open: bool,
  out1_open: bool,
  out0_pulled: bool,
  out1_pulled: bool,
  in_pulled: bool,
  stage_state: u8,
}

struct IdleSource;

impl OutHandler for IdleSource {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct DiscardingSink;

impl InHandler for DiscardingSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<i32>(InletId::new(0)).map(drop)
  }
}

struct SourceStage;

impl GraphStage for SourceStage {
  type Shape = Outlet<i32>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), out_connections);
    logic.set_out_handler(0, Box::new(IdleSource));
    Ok((logic, NotUsed))
  }
}

struct SinkStage;

impl GraphStage for SinkStage {
  type Shape = Inlet<i32>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    _out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, Vec::new());
    logic.set_in_handler(0, Box::new(DiscardingSink));
    Ok((logic, NotUsed))
  }
}

fn flags(init: &str) -> (bool, bool) {
  let args = init.split_once('(').map_or("", |(_, rest)| rest.trim_end_matches(')'));
  let mut values = args.split(',').map(|value| value.trim() == "true");
  (values.next().unwrap_or(false), values.next().unwrap_or(false))
}

fn wire<S>(stage: S) -> GraphInterpreter
where
  S: GraphStage<Shape = UniformFanOutShape<i32>>,
{
  let mut b = GraphDsl::new();
  let source = b.add(SourceStage);
  let junction = b.add(stage);
  let sink0 = b.add(SinkStage);
  let sink1 = b.add(SinkStage);
  b.connect(source, junction.inlet()).unwrap();
  b.connect(junction.out(0), sink0).unwrap();
  b.connect(junction.out(1), sink1).unwrap();
  let (mut interpreter, _) =
    b.build_closed().expect("closed fan-out graph").materialize(&MaterializationEnv::empty()).unwrap();
  interpreter.init();
  interpreter
}

fn build(init: &str) -> GraphInterpreter {
  if init.starts_with("initBcast") {
    let (eager_cancel, port1_non_eager) = flags(init);
    let non_eager: &[usize] = if port1_non_eager { &[1] } else { &[] };
    wire(Broadcast::<i32>::with_non_eager_cancel_outputs(2, eager_cancel, non_eager).unwrap())
  } else if init.starts_with("initBalance") {
    let (wait_for_all, eager_cancel) = flags(init);
    wire(Balance::<i32>::with_eager_cancel(2, wait_for_all, eager_cancel).unwrap())
  } else if init == "initPartition" {
    wire(Partition::<i32>::new(2, |_| OUT_OF_BOUNDS).unwrap())
  } else if init == "initWireTap" {
    wire(WireTap::<i32>::new())
  } else {
    panic!("unexpected Quint init action: {init}")
  }
}

fn pull(interpreter: &mut GraphInterpreter, sink: usize) {
  interpreter.with_stage_context(sink, |cx| cx.pull(InletId::new(0))).expect("sink running").expect("pull accepted");
  interpreter.execute(LIMIT);
}

fn cancel(interpreter: &mut GraphInterpreter, sink: usize) {
  interpreter.with_stage_context(sink, |cx| cx.cancel(InletId::new(0), None)).expect("sink running");
  interpreter.execute(LIMIT);
}

fn push(interpreter: &mut GraphInterpreter, value: i32) {
  interpreter
    .with_stage_context(SOURCE, |cx| cx.push(OutletId::new(0), value))
    .expect("source running")
    .expect("push accepted");
  interpreter.execute(LIMIT);
}

fn has_demand(state: PortState) -> bool {
  !state.in_closed && !state.out_closed && matches!(state.phase, PortPhase::Pulling | PortPhase::OutReady)
}

fn is_open(state: PortState) -> bool {
  !state.in_closed && !state.out_closed
}

fn stage_state(interpreter: &GraphInterpreter) -> u8 {
  if interpreter.port_state(1).in_failed || interpreter.port_state(2).in_failed {
    2
  } else if interpreter.port_state(0).in_closed {
    1
  } else {
    0
  }
}

fn apply(interpreter: &mut GraphInterpreter, action: &str) {
  match action {
    | "bcastPull0"
    | "balPull0"
    | "bugBroadcastPullsWithOneMissing"
    | "bugBalanceDropsWaitForAll"
    | "wireTapMainPull" => pull(interpreter, SINK0),
    | "bcastPull1" => pull(interpreter, SINK1),
    | "bcastPush" => push(interpreter, 7),
    | "bcastCancel1" | "balCancel1" | "bugBroadcastIgnoresEagerCancel" => cancel(interpreter, SINK1),
    | "wireTapTapCancel" | "bugWireTapCancelsMain" => cancel(interpreter, SINK1),
    | "partPushOob" => {
      pull(interpreter, SINK0);
      push(interpreter, 7);
    },
    | "idle" => {},
    | other => panic!("unexpected Quint action: {other}"),
  }
}

/// The first step and spec field whose observed value differs from the trace, with both values.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Mismatch {
  step: usize,
  field: &'static str,
  expected: String,
  actual: String,
}

fn check<V: PartialEq + fmt::Debug>(step: usize, field: &'static str, actual: V, expected: V) -> Result<(), Mismatch> {
  if actual == expected {
    Ok(())
  } else {
    Err(Mismatch { step, field, expected: format!("{expected:?}"), actual: format!("{actual:?}") })
  }
}

fn replay_run(rows: &[TraceRow]) -> Result<(), Mismatch> {
  let mut interpreter = build(&rows[0].action);
  for (idx, row) in rows.iter().enumerate() {
    if idx > 0 {
      apply(&mut interpreter, &row.action);
    }
    let actual_state = stage_state(&interpreter);
    check(idx, "stageState", actual_state, row.stage_state)?;
    check(idx, "inPulled", has_demand(interpreter.port_state(0)), row.in_pulled)?;
    if actual_state == 0 {
      check(idx, "out0Open", is_open(interpreter.port_state(1)), row.out0_open)?;
      check(idx, "out1Open", is_open(interpreter.port_state(2)), row.out1_open)?;
      check(idx, "out0Pulled", has_demand(interpreter.port_state(1)), row.out0_pulled)?;
      check(idx, "out1Pulled", has_demand(interpreter.port_state(2)), row.out1_pulled)?;
    }
  }
  Ok(())
}

fn traces(json: &str) -> BTreeMap<String, Vec<TraceRow>> {
  let traces: BTreeMap<String, Vec<TraceRow>> = serde_json::from_str(json).expect("decode fanout_routing traces");
  assert!(!traces.is_empty());
  traces
}

#[test]
fn fanout_routing_runs_replay() {
  for (run_name, rows) in &traces(include_str!("fanout_routing_traces.json")) {
    replay_run(rows).unwrap_or_else(|mismatch| panic!("{run_name}: {mismatch:?}"));
  }
}

/// Each broken trace with the first diverging step, field, trace value and observed value.
const EXPECTED_REJECTIONS: [(&str, usize, &str, &str, &str); 5] = [
  ("bugBalanceDropsWaitForAllTest", 1, "inPulled", "true", "false"),
  ("bugBroadcastIgnoresEagerCancelTest", 1, "stageState", "0", "1"),
  ("bugBroadcastPullsWithOneMissingTest", 1, "inPulled", "true", "false"),
  ("broadcastSyncPullPushTest", 1, "inPulled", "true", "false"),
  ("bugWireTapCancelsMainTest", 1, "stageState", "1", "0"),
];

#[test]
fn fanout_routing_rejects_broken_modes() {
  for fixture in [
    include_str!("fanout_routing_bug_runs_traces.json"),
    include_str!("fanout_routing_pull_with_one_missing_traces.json"),
  ] {
    for (run_name, rows) in &traces(fixture) {
      let expected = EXPECTED_REJECTIONS
        .iter()
        .find(|(name, ..)| name == run_name)
        .map(|&(_, step, field, expected, actual)| Mismatch {
          step,
          field,
          expected: expected.to_owned(),
          actual: actual.to_owned(),
        })
        .unwrap_or_else(|| panic!("{run_name}: no expected rejection recorded"));
      assert_eq!(
        replay_run(rows).err(),
        Some(expected),
        "{run_name}: the broken trace must fail on its own step, field and values"
      );
    }
  }
}
