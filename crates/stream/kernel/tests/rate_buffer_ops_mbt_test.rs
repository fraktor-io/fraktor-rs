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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/rate_buffer_ops_contract.qnt` driving `BufferStage`,
//! `BatchStage` (`batch` and `conflate`), `ExpandStage`, and `BatchBudget` /
//! `BufferOverflowPolicy` on one real `GraphInterpreter` (#1889).
//!
//! | Quint | Rust |
//! |---|---|
//! | `opMode == 0`, `overflow` | `BufferStage::new(2, strategy)` |
//! | `opMode == 1` | `BatchStage::weighted(2, cost, seed, aggregate)` |
//! | `opMode == 2` | `BatchStage::conflate_with_seed` (`max = 1`, zero cost) |
//! | `opMode == 3` | `ExpandStage::new` with a two-element iterator per element |
//! | `bufPushDirect` / `bufEnqueue` / `batchPush*` / `conflatePush` / `expandPush` | upstream pushes one element |
//! | `bufPull` / `batchPullFlush` / `conflatePull` / `expandPullFromIter` | downstream pulls once |
//! | `bufUpstreamComplete` / `expandUpstreamComplete` | upstream completes |
//! | `inPulled` / `outAvailable` | port state of the operator's inlet and outlet connections |
//! | `phase` | downstream `onComplete` (1) or `onError` (2) |
//! | `bufLen` | elements pushed by upstream minus elements delivered downstream |
//! | `hasAgg` / `hasPending` / `batchLeft` / `pendingCost` | counts and weights carried by the emitted aggregates |
//! | `expandIterRem` / `expanded` | elements of the current iterator delivered downstream |

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  fmt,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{expand::ExpandStage, BatchStage, BufferStage, FlowStage, OverflowStrategy},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_kernel_domain::{
  buffering::{BatchBudget, BatchStep, BufferOverflowAction, BufferOverflowPolicy, OverflowStrategyKind},
  port::PortPhase,
};
use serde::Deserialize;

const LIMIT: usize = 10_000;
const BUFFER_CAPACITY: u32 = 2;
const BATCH_MAX: i64 = 2;
const EXPAND_ITERATOR_LEN: usize = 2;
const IN_CONN: usize = 0;
const OUT_CONN: usize = 1;

#[derive(Deserialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  op_mode: i64,
  overflow: i64,
  phase: i64,
  buf_len: i64,
  out_available: bool,
  in_pulled: bool,
  upstream_done: bool,
  batch_left: i64,
  has_agg: bool,
  has_pending: bool,
  pending_cost: i64,
  expand_iter_rem: i64,
  expanded: bool,
}

/// The state variables of the model that the replay compares at every step.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  op_mode: i64,
  overflow: i64,
  phase: i64,
  buf_len: i64,
  out_available: bool,
  in_pulled: bool,
  upstream_done: bool,
  batch_left: i64,
  has_agg: bool,
  has_pending: bool,
  pending_cost: i64,
  expand_iter_rem: i64,
  expanded: bool,
}

impl TraceRow {
  fn expected(&self) -> Observed {
    Observed {
      op_mode: self.op_mode,
      overflow: self.overflow,
      phase: self.phase,
      buf_len: self.buf_len,
      out_available: self.out_available,
      in_pulled: self.in_pulled,
      upstream_done: self.upstream_done,
      batch_left: self.batch_left,
      has_agg: self.has_agg,
      has_pending: self.has_pending,
      pending_cost: self.pending_cost,
      expand_iter_rem: self.expand_iter_rem,
      expanded: self.expanded,
    }
  }
}

#[derive(Clone, Debug, PartialEq)]
enum Signal<T> {
  Next(T),
  Complete,
  Error(String),
}

type Log<T> = Arc<Mutex<Vec<T>>>;

struct ManualUpstream;

impl OutHandler for ManualUpstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Collector<T> {
  signals: Log<Signal<T>>,
}

impl<T: Send + 'static> InHandler for Collector<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(InletId::new(0))?;
    self.signals.lock().unwrap().push(Signal::Next(element));
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.signals.lock().unwrap().push(Signal::Complete);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.signals.lock().unwrap().push(Signal::Error(error.to_string()));
    Ok(())
  }
}

/// `manual upstream -> operator -> manual downstream` on one real `GraphInterpreter`.
struct Pipeline<In, Out> {
  interpreter: GraphInterpreter,
  signals: Log<Signal<Out>>,
  pushed: Vec<In>,
  upstream_done: bool,
}

impl<In: Clone + Send + 'static, Out: Clone + Send + 'static> Pipeline<In, Out> {
  fn new(operator: Box<dyn FlowStage<Mat = NotUsed>>) -> Self {
    let signals: Log<Signal<Out>> = Arc::new(Mutex::new(Vec::new()));
    let mut upstream = StageLogic::new(vec![], vec![IN_CONN]);
    upstream.set_out_handler(0, Box::new(ManualUpstream));
    let mut downstream = StageLogic::new(vec![OUT_CONN], vec![]);
    downstream.set_in_handler(0, Box::new(Collector { signals: signals.clone() }));
    let env = MaterializationEnv::empty();
    let attrs = Attributes::none();
    let cx = CreateContext::new(&attrs, &env);
    let (op_logic, _) = operator.create_logic_and_materialized_value(IN_CONN, OUT_CONN, &cx).expect("flow stage logic");
    let stages = vec![upstream, op_logic, downstream];
    let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
    let mut interpreter = GraphInterpreter::new(stages, connections);
    interpreter.init();
    interpreter.execute(LIMIT);
    Self { interpreter, signals, pushed: Vec::new(), upstream_done: false }
  }

  fn push(&mut self, element: In) {
    self.pushed.push(element.clone());
    self
      .interpreter
      .with_stage_context(0, |cx| cx.push(OutletId::new(0), element))
      .expect("upstream is running")
      .expect("operator pulled upstream");
    self.interpreter.execute(LIMIT);
  }

  fn complete(&mut self) {
    self.upstream_done = true;
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0))).expect("upstream is running");
    self.interpreter.execute(LIMIT);
  }

  fn pull(&mut self) {
    self
      .interpreter
      .with_stage_context(2, |cx| cx.pull(InletId::new(0)))
      .expect("downstream is running")
      .expect("downstream pull");
    self.interpreter.execute(LIMIT);
  }

  /// Completes upstream if needed and pulls until the operator terminates.
  fn drain(&mut self) {
    if !self.upstream_done {
      self.complete();
    }
    for _ in 0..16 {
      if self.phase() != 0 || self.out_available() {
        break;
      }
      self.pull();
    }
    assert_eq!(self.phase(), 1, "the operator completes once drained");
  }

  fn in_pulled(&self) -> bool {
    let ps = self.interpreter.port_state(IN_CONN);
    !ps.in_closed && ps.phase != PortPhase::InReady
  }

  fn out_available(&self) -> bool {
    let ps = self.interpreter.port_state(OUT_CONN);
    ps.phase == PortPhase::OutReady && !ps.out_closed
  }

  fn emitted(&self) -> Vec<Out> {
    let signals = self.signals.lock().unwrap();
    signals
      .iter()
      .filter_map(|signal| if let Signal::Next(value) = signal { Some(value.clone()) } else { None })
      .collect()
  }

  fn phase(&self) -> i64 {
    let signals = self.signals.lock().unwrap();
    match signals.last() {
      | Some(Signal::Complete) => 1,
      | Some(Signal::Error(_)) => 2,
      | _ => 0,
    }
  }
}

/// Weight of an element as chosen by the trace, and the aggregate `(elements, total weight)`.
type Weighted = (i64, i64);

enum Harness {
  Buffer { pipeline: Pipeline<i32, i32>, overflow: i64 },
  Batch { pipeline: Pipeline<i64, Weighted>, op_mode: i64, max: i64 },
  Expand { pipeline: Pipeline<i32, (i32, usize)> },
}

fn strategy_of(overflow: i64) -> OverflowStrategy {
  match overflow {
    | 0 => OverflowStrategy::DropHead,
    | 1 => OverflowStrategy::DropTail,
    | 2 => OverflowStrategy::DropBuffer,
    | 3 => OverflowStrategy::Backpressure,
    | 4 => OverflowStrategy::Fail,
    | other => panic!("unknown overflow strategy {other}"),
  }
}

impl Harness {
  fn new(row: &TraceRow) -> Self {
    match row.op_mode {
      | 0 => Harness::Buffer {
        pipeline: Pipeline::new(Box::new(BufferStage::<i32>::new(BUFFER_CAPACITY, strategy_of(row.overflow)))),
        overflow: row.overflow,
      },
      | 1 => Harness::Batch {
        pipeline: Pipeline::new(Box::new(BatchStage::weighted(BATCH_MAX, |cost: &i64| *cost, |cost| (1, cost), add))),
        op_mode: 1,
        max: BATCH_MAX,
      },
      | 2 => Harness::Batch {
        pipeline: Pipeline::new(Box::new(BatchStage::conflate_with_seed(|cost: i64| (1, cost), add))),
        op_mode: 2,
        max: 1,
      },
      | 3 => Harness::Expand {
        pipeline: Pipeline::new(Box::new(ExpandStage::new(|elem: i32| {
          (0..EXPAND_ITERATOR_LEN).map(move |index| (elem, index))
        }))),
      },
      | other => panic!("unknown opMode {other}"),
    }
  }

  fn push(&mut self, element: i64) {
    match self {
      | Harness::Buffer { pipeline, .. } => pipeline.push(i32::try_from(element).unwrap()),
      | Harness::Batch { pipeline, .. } => pipeline.push(element),
      | Harness::Expand { pipeline } => pipeline.push(i32::try_from(pipeline.pushed.len()).unwrap()),
    }
  }

  fn pull(&mut self) {
    match self {
      | Harness::Buffer { pipeline, .. } => pipeline.pull(),
      | Harness::Batch { pipeline, .. } => pipeline.pull(),
      | Harness::Expand { pipeline } => pipeline.pull(),
    }
  }

  fn complete(&mut self) {
    match self {
      | Harness::Buffer { pipeline, .. } => pipeline.complete(),
      | Harness::Batch { pipeline, .. } => pipeline.complete(),
      | Harness::Expand { pipeline } => pipeline.complete(),
    }
  }

  /// After the run, drains the operator and checks that the state the model holds was really kept:
  /// no element is lost and the aggregate left behind weighs what `batchLeft` says.
  fn drain_and_check(&mut self, last: &TraceRow) {
    match self {
      | Harness::Buffer { pipeline, overflow } => {
        pipeline.drain();
        if *overflow == 3 {
          let pushed: Vec<i32> = pipeline.pushed.clone();
          assert_eq!(pipeline.emitted(), pushed, "backpressure loses no element");
        }
      },
      | Harness::Batch { pipeline, max, .. } => {
        let before = pipeline.emitted().len();
        pipeline.drain();
        let emitted = pipeline.emitted();
        let count: i64 = emitted.iter().map(|(count, _)| count).sum();
        let weight: i64 = emitted.iter().map(|(_, weight)| weight).sum();
        assert_eq!(count, i64::try_from(pipeline.pushed.len()).unwrap(), "batch loses no element");
        assert_eq!(weight, pipeline.pushed.iter().sum::<i64>(), "batch loses no weight");
        if last.has_agg {
          assert_eq!(emitted[before].1, *max - last.batch_left, "the kept aggregate weighs max - batchLeft");
        }
      },
      | Harness::Expand { pipeline } => pipeline.drain(),
    }
  }

  fn observe(&self) -> Observed {
    match self {
      | Harness::Buffer { pipeline, overflow } => {
        let delivered = i64::try_from(pipeline.emitted().len()).unwrap();
        Observed {
          op_mode: 0,
          overflow: *overflow,
          phase: pipeline.phase(),
          buf_len: i64::try_from(pipeline.pushed.len()).unwrap() - delivered,
          out_available: pipeline.out_available(),
          in_pulled: pipeline.in_pulled(),
          upstream_done: pipeline.upstream_done,
          ..idle_batch_and_expand(BATCH_MAX)
        }
      },
      | Harness::Batch { pipeline, op_mode, max } => {
        let phase = pipeline.phase();
        let has_pending = phase == 0 && !pipeline.upstream_done && !pipeline.in_pulled();
        let pending_cost = if has_pending { *pipeline.pushed.last().unwrap() } else { 0 };
        let emitted = pipeline.emitted();
        let pushed_count = i64::try_from(pipeline.pushed.len()).unwrap();
        let emitted_count: i64 = emitted.iter().map(|(count, _)| count).sum();
        let pushed_weight: i64 = pipeline.pushed.iter().sum();
        let emitted_weight: i64 = emitted.iter().map(|(_, weight)| weight).sum();
        let agg_count = pushed_count - emitted_count - i64::from(has_pending);
        Observed {
          op_mode: *op_mode,
          overflow: 0,
          phase,
          buf_len: 0,
          out_available: pipeline.out_available(),
          in_pulled: pipeline.in_pulled(),
          upstream_done: pipeline.upstream_done,
          batch_left: max - (pushed_weight - emitted_weight - pending_cost),
          has_agg: agg_count > 0,
          has_pending,
          pending_cost,
          expand_iter_rem: 0,
          expanded: false,
        }
      },
      | Harness::Expand { pipeline } => {
        let current = i32::try_from(pipeline.pushed.len()).unwrap() - 1;
        let from_current = pipeline.emitted().iter().filter(|(elem, _)| *elem == current).count();
        let started = !pipeline.pushed.is_empty();
        Observed {
          op_mode: 3,
          overflow: 0,
          phase: pipeline.phase(),
          buf_len: 0,
          out_available: pipeline.out_available(),
          in_pulled: pipeline.in_pulled(),
          upstream_done: pipeline.upstream_done,
          expand_iter_rem: if started { i64::try_from(EXPAND_ITERATOR_LEN - from_current).unwrap() } else { 0 },
          expanded: from_current > 0,
          ..idle_batch_and_expand(BATCH_MAX)
        }
      },
    }
  }
}

fn add(agg: &Weighted, cost: i64) -> Weighted {
  (agg.0 + 1, agg.1 + cost)
}

/// The batch and expand variables of the model, untouched by the other modes.
fn idle_batch_and_expand(batch_left: i64) -> Observed {
  Observed {
    op_mode: 0,
    overflow: 0,
    phase: 0,
    buf_len: 0,
    out_available: false,
    in_pulled: false,
    upstream_done: false,
    batch_left,
    has_agg: false,
    has_pending: false,
    pending_cost: 0,
    expand_iter_rem: 0,
    expanded: false,
  }
}

/// `BufferOverflowPolicy::decide` agrees with the model's `bufEnqueue` on pulling and failing.
fn check_overflow_policy(previous: &TraceRow, row: &TraceRow) {
  let strategy = strategy_of(previous.overflow).kind();
  let len = u32::try_from(previous.buf_len).unwrap();
  let action = BufferOverflowPolicy::decide(strategy, len, BUFFER_CAPACITY);
  let pulls = !matches!(action, BufferOverflowAction::EnqueueAndBackpressure | BufferOverflowAction::FailOverflow);
  assert_eq!(pulls, row.in_pulled, "BufferOverflowPolicy::decide({strategy:?}, {len}) = {action:?}");
  assert_eq!(strategy == OverflowStrategyKind::Fail && action == BufferOverflowAction::FailOverflow, row.phase == 2);
}

/// `BatchBudget::try_consume` agrees with the model's `batchPush*` on deferring and on `batchLeft`.
fn check_batch_budget(previous: &TraceRow, row: &TraceRow, cost: i64) {
  let budget = BatchBudget {
    max: BATCH_MAX,
    left: previous.batch_left,
    has_agg: previous.has_agg,
    has_pending: previous.has_pending,
  };
  let (next, step) = budget.try_consume(cost);
  assert_eq!(step == BatchStep::DeferToPending, row.has_pending, "BatchBudget::try_consume({cost}) = {step:?}");
  assert_eq!(next.left, row.batch_left, "BatchBudget::try_consume({cost}).left");
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  actual: Observed,
  expected: Observed,
}

fn replay_run(run_name: &str, rows: &[TraceRow]) -> Result<(), Box<Divergence>> {
  let mut harness: Option<Harness> = None;
  for (idx, row) in rows.iter().enumerate() {
    let previous = if idx == 0 { row } else { &rows[idx - 1] };
    match row.action.as_str() {
      | "all" | "init" => harness = Some(Harness::new(row)),
      | "bufPushDirect" | "bufEnqueue" => harness.as_mut().expect("initialized").push(i64::try_from(idx).unwrap()),
      | "batchPushAggregate" => {
        // The weight is the model's `nondet cost`, read back from how much `batchLeft` dropped.
        harness.as_mut().expect("initialized").push(previous.batch_left - row.batch_left);
      },
      | "batchPushDeferPending" => harness.as_mut().expect("initialized").push(row.pending_cost),
      | "conflatePush" | "expandPush" => harness.as_mut().expect("initialized").push(0),
      | "bufPull" | "batchPullFlush" | "conflatePull" | "expandPullFromIter" => {
        harness.as_mut().expect("initialized").pull()
      },
      | "bufUpstreamComplete" | "expandUpstreamComplete" => harness.as_mut().expect("initialized").complete(),
      | "idle" => assert_ne!(previous.phase, 0, "{run_name} step {idx}: idle only after termination"),
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }
    let actual = harness.as_ref().expect("initialized").observe();
    let expected = row.expected();
    if actual != expected {
      return Err(Box::new(Divergence { step: idx, action: row.action.clone(), actual, expected }));
    }
    // The pure decisions of the domain crate agree with the model on the step the stage followed.
    if row.action == "bufEnqueue" {
      check_overflow_policy(previous, row);
    } else if row.action == "batchPushAggregate" {
      check_batch_budget(previous, row, previous.batch_left - row.batch_left);
    } else if row.action == "batchPushDeferPending" {
      check_batch_budget(previous, row, row.pending_cost);
    }
  }
  if let (Some(harness), Some(last)) = (harness.as_mut(), rows.last()) {
    harness.drain_and_check(last);
  }
  Ok(())
}

fn first_divergence(original: &[TraceRow], mutant: &[TraceRow]) -> usize {
  original
    .iter()
    .zip(mutant)
    .position(|(original, mutant)| original.action != mutant.action || original.expected() != mutant.expected())
    .expect("the mutant run departs from the original model")
}

fn load(json: &str, name: &str) -> BTreeMap<String, Vec<TraceRow>> {
  let traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(json).unwrap_or_else(|e| panic!("decode {name}: {e}"));
  assert!(!traces.is_empty(), "{name} holds no run");
  traces
}

#[test]
fn rate_buffer_ops_runs_replay() {
  let traces = load(include_str!("rate_buffer_ops_traces.json"), "rate_buffer_ops_traces.json");
  assert_eq!(traces.len(), 5, "the witness runs of every operator mode");
  for (run_name, rows) in &traces {
    if let Err(divergence) = replay_run(run_name, rows) {
      panic!("{run_name}: {divergence:?}");
    }
  }
}

struct Mutant {
  name: &'static str,
  json: &'static str,
  /// The action at which the mutant first departs from the original model.
  departs_at: &'static str,
}

impl fmt::Display for Mutant {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.name)
  }
}

#[test]
fn rate_buffer_ops_rejects_mutants() {
  let original = load(include_str!("rate_buffer_ops_traces.json"), "rate_buffer_ops_traces.json");
  let mutants = [
    Mutant {
      name: "backpressure_pulls_when_full",
      json: include_str!("rate_buffer_ops_backpressure_pulls_when_full_traces.json"),
      departs_at: "bufEnqueue",
    },
    Mutant {
      name: "batch_drops_pending_on_flush",
      json: include_str!("rate_buffer_ops_batch_drops_pending_on_flush_traces.json"),
      departs_at: "batchPullFlush",
    },
    Mutant {
      name: "conflate_pull_keeps_demand",
      json: include_str!("rate_buffer_ops_conflate_pull_keeps_demand_traces.json"),
      departs_at: "conflatePull",
    },
    Mutant {
      name: "expand_stays_running",
      json: include_str!("rate_buffer_ops_expand_stays_running_traces.json"),
      departs_at: "expandUpstreamComplete",
    },
  ];
  for mutant in &mutants {
    for (run_name, rows) in &load(mutant.json, mutant.name) {
      let model = &original[run_name];
      let step = first_divergence(model, rows);
      let divergence = replay_run(run_name, rows).expect_err("the stage follows the mutant");
      assert_eq!((divergence.step, divergence.action.as_str()), (step, mutant.departs_at), "{mutant}: {run_name}");
      assert_eq!(divergence.actual, model[step].expected(), "{mutant}: {run_name}: state of the original model");
      assert_eq!(divergence.expected, rows[step].expected(), "{mutant}: {run_name}: state of the mutant");
    }
  }
}
