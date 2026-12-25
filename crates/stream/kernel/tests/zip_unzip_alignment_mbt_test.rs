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

//! 1:1 replay of `specs/interface/zip_unzip_alignment_contract.qnt` on the real `Zip`, `ZipAll`, `ZipLatest` and
//! `Unzip` stages wired by `GraphDsl` (#718).
//!
//! A push action pushes from a source, an emit, zip-all pull or unzip pull is a sink pull, a close
//! completes a source and an unzip cancel cancels a sink. Sinks never pull on their own, so a push
//! emits only while a zip-all pull is pending. Every spec field is read from the running graph after
//! every step:
//! - `inNAvail`: an element waits on the junction inlet (Zip, ZipAll); for ZipLatest, which grabs on
//!   push, the latest element of side `N` is not yet in an emitted pair.
//! - `inNClosed`: source `N` completed rather than being cancelled by the junction.
//! - `inNSeen`: the junction pulled and received an element from side `N`.
//! - `outNPulled` / `upPulled`: the pull on that connection reached the upstream stage.
//! - `outNClosed`: the downstream of output `N` cancelled it.
//! - `stageState`: 1 once a sink received completion, 2 once every upstream was cancelled.
//! - `emitCount`: elements the sinks received.
//! - `zipEmittedIncomplete`: a Zip or ZipAll pair joined elements of different rounds without a pad.
//! - `unzipPulledEarly`: the unzip pulled upstream while an open output had not pulled.
//! - `zipAllCompletedWithoutDemand`: the ZipAll sink received completion on a step that neither
//!   pulled the sink nor started with a sink pull pending.
//! - Ports a stage kind lacks (the second zip outlet, the unzip's zip inlets) read as initial.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  marker::PhantomData,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{
    zip_unzip::{FanInShape2, Unzip, Zip, ZipAll, ZipLatest},
    GraphDsl, GraphStage,
  },
  interpreter::GraphInterpreter,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_kernel_domain::port::{PortPhase, PortState};
use serde::Deserialize;

const LIMIT: usize = 1_000;
const PADS: (i64, i64) = (-1, -2);
const ROUND: i64 = 100;
/// Quint actions replayed as a pull from the zip sink.
const ZIP_DEMANDS: [&str; 6] = [
  "zipEmitPair",
  "zipAllEmitPadded",
  "zipAllPull",
  "zipLatestEmit",
  "bugZipEmitsSingleInput",
  "bugZipLatestEmitsBeforeBothReady",
];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TraceRow {
  action: String,
  op_kind: u8,
  eager_complete: bool,
  in0_avail: bool,
  in1_avail: bool,
  in0_closed: bool,
  in1_closed: bool,
  in0_seen: bool,
  in1_seen: bool,
  out0_pulled: bool,
  out1_pulled: bool,
  out0_closed: bool,
  out1_closed: bool,
  up_pulled: bool,
  stage_state: u8,
  emit_count: i64,
  zip_emitted_incomplete: bool,
  unzip_pulled_early: bool,
  zip_all_completed_without_demand: bool,
}

type Flag = Arc<AtomicBool>;

fn raised(flag: &AtomicBool) -> bool {
  flag.load(Ordering::SeqCst)
}

struct ProbeSource {
  cancelled: Flag,
}

impl OutHandler for ProbeSource {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.cancelled.store(true, Ordering::SeqCst);
    cx.cancel_stage(cause);
    Ok(())
  }
}

struct SourceStage<T> {
  cancelled: Flag,
  _marker: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> GraphStage for SourceStage<T> {
  type Shape = Outlet<T>;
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
    logic.set_out_handler(0, Box::new(ProbeSource { cancelled: self.cancelled.clone() }));
    Ok((logic, NotUsed))
  }
}

#[derive(Default)]
struct Received<T> {
  elements: Mutex<Vec<T>>,
  finished: AtomicBool,
}

struct RecordingSink<T> {
  received: Arc<Received<T>>,
}

impl<T: Send + 'static> InHandler for RecordingSink<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: T = cx.grab(InletId::new(0))?;
    self.received.elements.lock().unwrap().push(element);
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.received.finished.store(true, Ordering::SeqCst);
    cx.complete_stage();
    Ok(())
  }
}

struct SinkStage<T> {
  received: Arc<Received<T>>,
}

impl<T: Send + 'static> GraphStage for SinkStage<T> {
  type Shape = Inlet<T>;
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

fn source<T>(cancelled: &Flag) -> SourceStage<T> {
  SourceStage { cancelled: cancelled.clone(), _marker: PhantomData }
}

/// Stage ids and connection ids of the replayed graph.
const ZIP_SOURCES: [usize; 2] = [0, 1];
const ZIP_SINK: usize = 3;
const ZIP_INS: [usize; 2] = [0, 1];
const ZIP_OUT: usize = 2;
const UNZIP_SINKS: [usize; 2] = [2, 3];
const UNZIP_IN: usize = 0;
const UNZIP_OUTS: [usize; 2] = [1, 2];

enum Wiring {
  Zip { pairs: Arc<Received<(i64, i64)>>, cancelled: [Flag; 2], pushed: [Vec<i64>; 2], completed_without_demand: bool },
  Unzip { outs: [Arc<Received<i64>>; 2], cancelled: Flag, pulled_early: bool },
}

struct Replay {
  op_kind: u8,
  eager_complete: bool,
  interpreter: GraphInterpreter,
  wiring: Wiring,
}

fn materialize(b: GraphDsl) -> GraphInterpreter {
  let (mut interpreter, _) =
    b.build_closed().expect("closed zip graph").materialize(&MaterializationEnv::empty()).expect("materialize");
  interpreter.init();
  interpreter.execute(LIMIT);
  interpreter
}

fn wire_zip<S>(stage: S, pairs: &Arc<Received<(i64, i64)>>, cancelled: &[Flag; 2]) -> GraphInterpreter
where
  S: GraphStage<Shape = FanInShape2<i64, i64, (i64, i64)>>,
{
  let mut b = GraphDsl::new();
  let source0 = b.add(source::<i64>(&cancelled[0]));
  let source1 = b.add(source::<i64>(&cancelled[1]));
  let junction = b.add(stage);
  let sink = b.add(SinkStage { received: pairs.clone() });
  b.connect(source0, junction.in0()).unwrap();
  b.connect(source1, junction.in1()).unwrap();
  b.connect(junction.out(), sink).unwrap();
  materialize(b)
}

fn wire_unzip(outs: &[Arc<Received<i64>>; 2], cancelled: &Flag) -> GraphInterpreter {
  let mut b = GraphDsl::new();
  let upstream = b.add(source::<(i64, i64)>(cancelled));
  let junction = b.add(Unzip::<i64, i64>::new());
  let sink0 = b.add(SinkStage { received: outs[0].clone() });
  let sink1 = b.add(SinkStage { received: outs[1].clone() });
  b.connect(upstream, junction.inlet()).unwrap();
  b.connect(junction.out0(), sink0).unwrap();
  b.connect(junction.out1(), sink1).unwrap();
  materialize(b)
}

impl Replay {
  fn new(init: &str) -> Self {
    let args = init.trim_start_matches("initOp(").trim_end_matches(')');
    let (kind, eager) = args.split_once(", ").expect("initOp(kind, eagerComplete)");
    let (op_kind, eager_complete): (u8, bool) = (kind.parse().expect("opKind"), eager == "true");
    let (interpreter, wiring) = if op_kind == 3 {
      let outs = [Arc::default(), Arc::default()];
      let cancelled = Flag::default();
      (wire_unzip(&outs, &cancelled), Wiring::Unzip { outs, cancelled, pulled_early: false })
    } else {
      let pairs = Arc::default();
      let cancelled = [Flag::default(), Flag::default()];
      let interpreter = match op_kind {
        | 0 => wire_zip(Zip::<i64, i64>::new(), &pairs, &cancelled),
        | 1 => wire_zip(ZipAll::new(PADS.0, PADS.1), &pairs, &cancelled),
        | 2 => wire_zip(ZipLatest::<i64, i64>::new(eager_complete), &pairs, &cancelled),
        | other => panic!("unknown opKind {other}"),
      };
      (interpreter, Wiring::Zip { pairs, cancelled, pushed: [Vec::new(), Vec::new()], completed_without_demand: false })
    };
    Self { op_kind, eager_complete, interpreter, wiring }
  }

  fn port(&self, conn: usize) -> PortState {
    self.interpreter.port_state(conn)
  }

  fn pulled(&self, conn: usize) -> bool {
    let port = self.port(conn);
    !port.in_closed && port.phase == PortPhase::OutReady
  }

  fn push(&mut self, side: usize) {
    let Wiring::Zip { pushed, .. } = &mut self.wiring else { panic!("push on an unzip graph") };
    let value = ROUND * (side as i64 + 1) + pushed[side].len() as i64 + 1;
    let accepted = self
      .interpreter
      .with_stage_context(ZIP_SOURCES[side], |cx| cx.push(OutletId::new(0), value).is_ok())
      .unwrap_or(false);
    if accepted {
      pushed[side].push(value);
    }
    self.interpreter.execute(LIMIT);
  }

  fn complete(&mut self, side: usize) {
    self.interpreter.with_stage_context(ZIP_SOURCES[side], |cx| cx.complete(OutletId::new(0)));
    self.interpreter.execute(LIMIT);
  }

  fn demand(&mut self, sink: usize) {
    self.interpreter.with_stage_context(sink, |cx| cx.pull(InletId::new(0)).is_ok());
    self.interpreter.execute(LIMIT);
  }

  fn cancel(&mut self, sink: usize) {
    self.interpreter.with_stage_context(sink, |cx| cx.cancel(InletId::new(0), None));
    self.interpreter.execute(LIMIT);
  }

  fn apply(&mut self, action: &str) {
    let demanded = ZIP_DEMANDS.contains(&action);
    let before = self.zip_completion_watch();
    match action {
      | "zipPush0" => self.push(0),
      | "zipPush1" => self.push(1),
      | _ if demanded => self.demand(ZIP_SINK),
      | "zipUpstream0Finish" | "zipAllClose0" | "zipLatestClose0" | "bugZipAllCompletesOnFirstClose" => {
        self.complete(0)
      },
      | "zipAllClose1" | "zipLatestClose1" | "bugZipAllCompletesWithoutDemand" => self.complete(1),
      | "unzipPull0" | "bugUnzipPullsWithOneMissing" => self.demand(UNZIP_SINKS[0]),
      | "unzipPull1" => self.demand(UNZIP_SINKS[1]),
      | "unzipCancel0" => self.cancel(UNZIP_SINKS[0]),
      | "unzipCancel1" => self.cancel(UNZIP_SINKS[1]),
      | "idle" => {},
      | other => panic!("unexpected Quint action: {other}"),
    }
    self.latch_unzip_pull();
    self.latch_zip_all_completion(before, demanded);
  }

  /// Whether a zip sink pull is pending and whether the zip sink already completed.
  fn zip_completion_watch(&self) -> (bool, bool) {
    match &self.wiring {
      | Wiring::Zip { pairs, .. } => (self.pulled(ZIP_OUT), raised(&pairs.finished)),
      | Wiring::Unzip { .. } => (false, false),
    }
  }

  fn latch_zip_all_completion(&mut self, (pending, finished_before): (bool, bool), demanded: bool) {
    let op_kind = self.op_kind;
    if let Wiring::Zip { pairs, completed_without_demand, .. } = &mut self.wiring {
      *completed_without_demand |= op_kind == 1 && !finished_before && raised(&pairs.finished) && !pending && !demanded;
    }
  }

  fn latch_unzip_pull(&mut self) {
    if !matches!(self.wiring, Wiring::Unzip { .. }) {
      return;
    }
    let early = self.pulled(UNZIP_IN) && UNZIP_OUTS.iter().any(|&out| !self.pulled(out) && !self.port(out).in_closed);
    if let Wiring::Unzip { pulled_early, .. } = &mut self.wiring {
      *pulled_early |= early;
    }
  }

  fn observe(&self) -> Observed {
    let mut observed = Observed { op_kind: self.op_kind, eager_complete: self.eager_complete, ..Observed::default() };
    match &self.wiring {
      | Wiring::Zip { pairs, cancelled, pushed, completed_without_demand } => {
        let emitted = pairs.elements.lock().unwrap().clone();
        let last = emitted.last().map(|&(left, right)| [left, right]);
        let avail = |side: usize| match self.op_kind {
          | 2 => pushed[side].last().is_some_and(|value| last.is_none_or(|pair| pair[side] != *value)),
          | _ => self.interpreter.connection(ZIP_INS[side]).has_available_element(),
        };
        let closed = |side: usize| self.port(ZIP_INS[side]).out_closed && !raised(&cancelled[side]);
        observed.in_avail = [avail(0), avail(1)];
        observed.in_closed = [closed(0), closed(1)];
        observed.in_seen = [!pushed[0].is_empty(), !pushed[1].is_empty()];
        observed.out_pulled[0] = self.pulled(ZIP_OUT);
        observed.out_closed[0] = self.port(ZIP_OUT).in_closed && !raised(&pairs.finished);
        observed.stage_state = stage_state(raised(&pairs.finished), cancelled.iter().all(|flag| raised(flag)));
        observed.emit_count = emitted.len() as i64;
        observed.zip_emitted_incomplete = self.op_kind != 2
          && emitted.iter().any(|&(left, right)| left != PADS.0 && right != PADS.1 && left % ROUND != right % ROUND);
        observed.zip_all_completed_without_demand = *completed_without_demand;
      },
      | Wiring::Unzip { outs, cancelled, pulled_early } => {
        observed.in_closed[0] = self.port(UNZIP_IN).out_closed && !raised(cancelled);
        observed.out_pulled = UNZIP_OUTS.map(|out| self.pulled(out));
        observed.out_closed = [0, 1].map(|i| self.port(UNZIP_OUTS[i]).in_closed && !raised(&outs[i].finished));
        observed.up_pulled = self.pulled(UNZIP_IN);
        observed.stage_state = stage_state(outs.iter().any(|out| raised(&out.finished)), raised(cancelled));
        observed.emit_count = outs.iter().map(|out| out.elements.lock().unwrap().len() as i64).sum();
        observed.unzip_pulled_early = *pulled_early;
      },
    }
    observed
  }
}

const fn stage_state(completed: bool, cancelled: bool) -> u8 {
  match (completed, cancelled) {
    | (true, _) => 1,
    | (false, true) => 2,
    | (false, false) => 0,
  }
}

#[derive(Default)]
struct Observed {
  op_kind: u8,
  eager_complete: bool,
  in_avail: [bool; 2],
  in_closed: [bool; 2],
  in_seen: [bool; 2],
  out_pulled: [bool; 2],
  out_closed: [bool; 2],
  up_pulled: bool,
  stage_state: u8,
  emit_count: i64,
  zip_emitted_incomplete: bool,
  unzip_pulled_early: bool,
  zip_all_completed_without_demand: bool,
}

/// The first step and spec field whose observed value differs from the trace, with the trace's
/// value and the observed one (booleans as 0 and 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Mismatch {
  step: usize,
  field: &'static str,
  expected: i64,
  actual: i64,
}

fn check<V: Into<i64>>(step: usize, field: &'static str, actual: V, expected: V) -> Result<(), Mismatch> {
  let (actual, expected) = (actual.into(), expected.into());
  (actual == expected).then_some(()).ok_or(Mismatch { step, field, expected, actual })
}

fn compare(step: usize, o: &Observed, row: &TraceRow) -> Result<(), Mismatch> {
  check(step, "opKind", o.op_kind, row.op_kind)?;
  check(step, "eagerComplete", o.eager_complete, row.eager_complete)?;
  check(step, "in0Avail", o.in_avail[0], row.in0_avail)?;
  check(step, "in1Avail", o.in_avail[1], row.in1_avail)?;
  check(step, "in0Closed", o.in_closed[0], row.in0_closed)?;
  check(step, "in1Closed", o.in_closed[1], row.in1_closed)?;
  check(step, "in0Seen", o.in_seen[0], row.in0_seen)?;
  check(step, "in1Seen", o.in_seen[1], row.in1_seen)?;
  check(step, "out0Pulled", o.out_pulled[0], row.out0_pulled)?;
  check(step, "out1Pulled", o.out_pulled[1], row.out1_pulled)?;
  check(step, "out0Closed", o.out_closed[0], row.out0_closed)?;
  check(step, "out1Closed", o.out_closed[1], row.out1_closed)?;
  check(step, "upPulled", o.up_pulled, row.up_pulled)?;
  check(step, "stageState", o.stage_state, row.stage_state)?;
  check(step, "emitCount", o.emit_count, row.emit_count)?;
  check(step, "zipEmittedIncomplete", o.zip_emitted_incomplete, row.zip_emitted_incomplete)?;
  check(step, "unzipPulledEarly", o.unzip_pulled_early, row.unzip_pulled_early)?;
  check(step, "zipAllCompletedWithoutDemand", o.zip_all_completed_without_demand, row.zip_all_completed_without_demand)
}

/// Replays `rows` and returns the pairs the zip sink received.
fn replay_run(rows: &[TraceRow]) -> Result<Vec<(i64, i64)>, Mismatch> {
  let mut replay = Replay::new(&rows[0].action);
  for (step, row) in rows.iter().enumerate() {
    if step > 0 {
      replay.apply(&row.action);
    }
    compare(step, &replay.observe(), row)?;
  }
  Ok(match &replay.wiring {
    | Wiring::Zip { pairs, .. } => pairs.elements.lock().unwrap().clone(),
    | Wiring::Unzip { .. } => Vec::new(),
  })
}

fn traces(json: &str) -> BTreeMap<String, Vec<TraceRow>> {
  let traces: BTreeMap<String, Vec<TraceRow>> = serde_json::from_str(json).expect("decode zip_unzip_alignment traces");
  assert!(!traces.is_empty());
  traces
}

/// Side `N`'s `k`-th accepted push carries `100 * (N + 1) + k`; a completed ZipAll side pads with `PADS`.
const EXPECTED_PAIRS: [(&str, &[(i64, i64)]); 7] = [
  ("unzipBothOutputsPullSyncTest", &[]),
  ("unzipContinuesAfterOneCancelAndCancelsOnBothTest", &[]),
  ("zipAllDrainedWaitsForDemandTest", &[]),
  ("zipAllNormalPairThenPadAndCompleteTest", &[(101, 201), (PADS.0, 202)]),
  ("zipAllPendingPullEmitsAndCompletesTest", &[(101, 201), (PADS.0, 202)]),
  ("zipLatestNonEagerAndEagerCloseTest", &[(101, 201), (101, 202)]),
  ("zipSyncPairAndCompleteTest", &[(101, 201)]),
];

#[test]
fn zip_unzip_alignment_runs_replay() {
  let runs = traces(include_str!("zip_unzip_alignment_traces.json"));
  let names: Vec<&str> = runs.keys().map(String::as_str).collect();
  assert_eq!(names, EXPECTED_PAIRS.map(|(name, _)| name));
  for ((run_name, rows), (_, pairs)) in runs.iter().zip(EXPECTED_PAIRS) {
    let emitted = replay_run(rows).unwrap_or_else(|mismatch| panic!("{run_name}: {mismatch:?}"));
    assert_eq!(emitted, pairs, "{run_name}: emitted pairs");
  }
}

const EXPECTED_REJECTIONS: [(&str, Mismatch); 7] = [
  ("bugZipEmitsSingleInputTest", Mismatch { step: 2, field: "in0Avail", expected: 0, actual: 1 }),
  ("bugZipAllCompletesOnFirstCloseTest", Mismatch { step: 1, field: "stageState", expected: 1, actual: 0 }),
  ("bugZipAllCompletesWithoutDemandTest", Mismatch { step: 2, field: "stageState", expected: 1, actual: 0 }),
  ("bugZipLatestEmitsBeforeBothReadyTest", Mismatch { step: 2, field: "in0Avail", expected: 0, actual: 1 }),
  ("bugUnzipPullsWithOneMissingTest", Mismatch { step: 1, field: "upPulled", expected: 1, actual: 0 }),
  ("zipSyncPairAndCompleteTest", Mismatch { step: 4, field: "stageState", expected: 0, actual: 1 }),
  ("unzipContinuesAfterOneCancelAndCancelsOnBothTest", Mismatch { step: 2, field: "upPulled", expected: 0, actual: 1 }),
];

#[test]
fn zip_unzip_alignment_rejects_broken_modes() {
  let mut rejected = 0;
  for fixture in [
    include_str!("zip_unzip_alignment_bug_runs_traces.json"),
    include_str!("zip_unzip_alignment_zip_finish_never_completes_traces.json"),
    include_str!("zip_unzip_alignment_unzip_pull_ignores_cancelled_output_traces.json"),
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
        "{run_name}: the broken trace must fail on its own step, field and values"
      );
      rejected += 1;
    }
  }
  assert_eq!(rejected, EXPECTED_REJECTIONS.len());
}
