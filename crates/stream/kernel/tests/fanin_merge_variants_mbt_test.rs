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

//! 1:1 replay of `specs/interface/fanin_merge_variants_contract.qnt` on the real `Merge` and `MergePrioritized`
//! stages wired by `GraphDsl` (#1891).
//!
//! `arriveNWith(v)` pushes `10 * N + v` from source `N` while the sink has no demand, so the
//! element waits at the junction inlet; an emit action is a sink pull; `upstreamNFinish` completes
//! source `N`. The sink records how many elements arrived and from which side the last came.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  fmt,
  sync::{
    atomic::{AtomicI64, AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{
    junction::{Merge, MergePrioritized},
    GraphDsl, GraphStage,
  },
  interpreter::GraphInterpreter,
  shape::{Inlet, InletId, Outlet, OutletId, UniformFanInShape},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use serde::Deserialize;

const LIMIT: usize = 1_000;
const SOURCE0: usize = 0;
const SOURCE1: usize = 1;
const SINK: usize = 3;
const IN0: usize = 0;
const IN1: usize = 1;
const OUT: usize = 2;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  in0_open: bool,
  in1_open: bool,
  in0_avail: bool,
  in1_avail: bool,
  last_emitted_side: i64,
  stage_state: u8,
  emit_count: usize,
}

struct IdleSource;

impl OutHandler for IdleSource {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct SourceStage;

impl GraphStage for SourceStage {
  type Shape = Outlet<i64>;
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

#[derive(Clone)]
struct Received {
  count: Arc<AtomicUsize>,
  last_side: Arc<AtomicI64>,
}

struct RecordingSink {
  received: Received,
}

impl InHandler for RecordingSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value: i64 = cx.grab(InletId::new(0))?;
    self.received.count.fetch_add(1, Ordering::SeqCst);
    self.received.last_side.store(value / 10, Ordering::SeqCst);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct SinkStage {
  received: Received,
}

impl GraphStage for SinkStage {
  type Shape = Inlet<i64>;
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
    logic.set_in_handler(0, Box::new(RecordingSink { received: self.received.clone() }));
    Ok((logic, NotUsed))
  }
}

fn init_args(init: &str) -> (u8, bool) {
  let args = init.trim_start_matches("initOp(").trim_end_matches(')');
  let (kind, eager) = args.split_once(',').expect("initOp(kind, eagerComplete)");
  (kind.trim().parse().expect("opKind"), eager.trim() == "true")
}

fn wire<S>(stage: S, received: Received) -> GraphInterpreter
where
  S: GraphStage<Shape = UniformFanInShape<i64>>,
{
  let mut b = GraphDsl::new();
  let source0 = b.add(SourceStage);
  let source1 = b.add(SourceStage);
  let junction = b.add(stage);
  let sink = b.add(SinkStage { received });
  b.connect(source0, junction.in_port(0)).unwrap();
  b.connect(source1, junction.in_port(1)).unwrap();
  b.connect(junction.outlet(), sink).unwrap();
  let (mut interpreter, _) =
    b.build_closed().expect("closed fan-in graph").materialize(&MaterializationEnv::empty()).unwrap();
  interpreter.init();
  interpreter.execute(LIMIT);
  interpreter
}

fn build(init: &str, received: Received) -> GraphInterpreter {
  match init_args(init) {
    | (0, eager) => wire(Merge::<i64>::new(2, eager).unwrap(), received),
    | (2, eager) => wire(MergePrioritized::<i64>::new(&[1, 1], eager).unwrap(), received),
    | (kind, _) => panic!("opKind {kind} is not implemented in stage 5B-1"),
  }
}

fn arrive(interpreter: &mut GraphInterpreter, source: usize, action: &str) {
  let value: i64 = action.split_once('(').and_then(|(_, rest)| rest.trim_end_matches(')').parse().ok()).expect("value");
  interpreter
    .with_stage_context(source, |cx| cx.push(OutletId::new(0), 10 * source as i64 + value))
    .expect("source running")
    .expect("junction pulled the source");
  interpreter.execute(LIMIT);
}

fn finish(interpreter: &mut GraphInterpreter, source: usize) {
  interpreter.with_stage_context(source, |cx| cx.complete(OutletId::new(0))).expect("source running");
  interpreter.execute(LIMIT);
}

fn emit(interpreter: &mut GraphInterpreter) {
  interpreter.with_stage_context(SINK, |cx| cx.pull(InletId::new(0))).expect("sink running").expect("pull accepted");
  interpreter.execute(LIMIT);
}

fn apply(interpreter: &mut GraphInterpreter, action: &str) {
  match action {
    | a if a.starts_with("arrive0With") => arrive(interpreter, SOURCE0, a),
    | a if a.starts_with("arrive1With") => arrive(interpreter, SOURCE1, a),
    | "mergeEmit" | "mergePrioritizedPick" | "bugMergePrioritizedPicksUnavailable" => emit(interpreter),
    | "upstream0Finish" => finish(interpreter, SOURCE0),
    | "upstream1Finish" => finish(interpreter, SOURCE1),
    | "idle" => {},
    | other => panic!("unexpected Quint action: {other}"),
  }
}

fn stage_state(interpreter: &GraphInterpreter) -> u8 {
  let out = interpreter.port_state(OUT);
  if out.in_failed {
    2
  } else if out.out_closed {
    1
  } else {
    0
  }
}

fn available(interpreter: &GraphInterpreter, conn: usize) -> bool {
  interpreter.connection(conn).has_available_element()
}

/// The first step and spec field whose observed value differs from the trace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Mismatch {
  step: usize,
  field: &'static str,
}

fn check<V: PartialEq + fmt::Debug>(step: usize, field: &'static str, actual: V, expected: V) -> Result<(), Mismatch> {
  if actual == expected {
    Ok(())
  } else {
    Err(Mismatch { step, field })
  }
}

fn replay_run(rows: &[TraceRow]) -> Result<(), Mismatch> {
  let received = Received { count: Arc::new(AtomicUsize::new(0)), last_side: Arc::new(AtomicI64::new(-1)) };
  let mut interpreter = build(&rows[0].action, received.clone());
  for (idx, row) in rows.iter().enumerate() {
    if idx > 0 {
      apply(&mut interpreter, &row.action);
    }
    check(idx, "in0Open", !interpreter.port_state(IN0).in_closed, row.in0_open)?;
    check(idx, "in1Open", !interpreter.port_state(IN1).in_closed, row.in1_open)?;
    check(idx, "in0Avail", available(&interpreter, IN0), row.in0_avail)?;
    check(idx, "in1Avail", available(&interpreter, IN1), row.in1_avail)?;
    check(idx, "emitCount", received.count.load(Ordering::SeqCst), row.emit_count)?;
    check(idx, "lastEmittedSide", received.last_side.load(Ordering::SeqCst), row.last_emitted_side)?;
    check(idx, "stageState", stage_state(&interpreter), row.stage_state)?;
  }
  Ok(())
}

fn traces(json: &str) -> BTreeMap<String, Vec<TraceRow>> {
  let traces: BTreeMap<String, Vec<TraceRow>> = serde_json::from_str(json).expect("decode fanin_merge_variants traces");
  assert!(!traces.is_empty());
  traces
}

#[test]
fn fanin_merge_variants_runs_replay() {
  for (run_name, rows) in &traces(include_str!("fanin_merge_variants_traces.json")) {
    replay_run(rows).unwrap_or_else(|mismatch| panic!("{run_name}: {mismatch:?}"));
  }
}

const EXPECTED_REJECTIONS: [(&str, Mismatch); 2] = [
  ("bugMergePrioritizedPicksUnavailableTest", Mismatch { step: 1, field: "emitCount" }),
  ("mergeEagerCompleteTest", Mismatch { step: 2, field: "in1Open" }),
];

#[test]
fn fanin_merge_variants_rejects_broken_modes() {
  for fixture in [
    include_str!("fanin_merge_variants_bug_runs_traces.json"),
    include_str!("fanin_merge_variants_eager_keeps_other_open_traces.json"),
  ] {
    for (run_name, rows) in &traces(fixture) {
      let expected = EXPECTED_REJECTIONS
        .iter()
        .find(|(name, _)| name == run_name)
        .map(|(_, mismatch)| *mismatch)
        .unwrap_or_else(|| panic!("{run_name}: no expected rejection recorded"));
      assert_eq!(
        replay_run(rows).err(),
        Some(expected),
        "{run_name}: the broken trace must fail on its own step and field"
      );
    }
  }
}
