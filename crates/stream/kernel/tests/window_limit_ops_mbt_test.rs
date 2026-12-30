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

//! 1:1 replay of `specs/interface/window_limit_ops_contract.qnt` on the real windowing, limit, take, drop and
//! intersperse stages, one `GraphInterpreter` per run (#717).
//!
//! | `opMode` | Rust operator |
//! |---|---|
//! | 0 | `GroupedWeightedStage::try_new(paramN, cost 1)` |
//! | 1 | `GroupedAdjacentByWeightedStage::new(key, paramN, cost 1)`, key = element / 100 |
//! | 2 | `SlidingStage::new(paramN, paramStep)` |
//! | 3 | `FlowWithContext::limit_weighted(max, cost = element)` |
//! | 4 / 5 | `FlowWithContext::take(n)` / `FlowWithContext::drop(n)` |
//! | 6 | `IntersperseStage::new(Some(START), INJECT, Some(END))` |
//!
//! A push action pushes one numbered element. `gaPushNewKey` changes the key. `limitPush` pushes an
//! element whose cost is the trace's `limitLeft` decrease. A complete action completes upstream.
//! The downstream pulls again after every element, so one step covers a whole `emitMultiple` and a
//! completion flush. Every spec field is read from the running graph after every step:
//! - `phase`: the downstream saw completion (1) or failure (2).
//! - `emittedCount`: elements the downstream received; groups and windows count once.
//! - `droppedCount` (drop): pushed elements that never reached the downstream.
//! - `curWeight` / `bufLen` (grouping): pushed weight not yet in an emitted group.
//! - `bufLen` (sliding): pushed elements from the first one the next window may hold, or the
//!   length of the window this push emitted.
//! - `limitLeft`: the remaining budget implied by what was emitted, minus the rejected cost after a
//!   limit failure.
//! - `preCompleteBufLen` / `flushedOnComplete`: `bufLen` before completion, and whether completion
//!   emitted a group.
//! - `intersperseState` / `intersperseInputCount`: whether an input element and completion reached
//!   the downstream, and how many inputs did.
//!
//! A mode keeps the trace's initial value for each field it never touches. `opMode`, `paramN` and
//! `paramStep` are the configuration the operator accepted.

extern crate fraktor_actor;

mod quint_replays {
  mod flow_bench;

  pub(super) use flow_bench::flow_between;
}

use std::{
  any::Any,
  collections::BTreeMap,
  panic::catch_unwind,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  attributes::Attributes,
  dsl::Flow,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{
    windowing::{GroupedAdjacentByWeightedStage, GroupedWeightedStage, IntersperseStage, SlidingStage},
    FlowStage,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use quint_replays::flow_between;
use serde::Deserialize;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const START: i64 = -1;
const INJECT: i64 = -2;
const END: i64 = -3;
const KEY_SPAN: i64 = 100;

#[derive(Deserialize, Clone)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Row {
  action: String,
  op_mode: u8,
  phase: u8,
  param_n: usize,
  param_step: usize,
  cur_weight: usize,
  buf_len: usize,
  limit_left: i64,
  emitted_count: usize,
  dropped_count: usize,
  pre_complete_buf_len: usize,
  flushed_on_complete: bool,
  intersperse_state: u8,
  intersperse_input_count: usize,
}

#[derive(Default)]
struct Received {
  emissions: Vec<Vec<i64>>,
  phase: u8,
}

struct Sink(Arc<Mutex<Received>>);

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab_any(IN).expect("an element was pushed");
    self.0.lock().unwrap().emissions.push(flatten(element));
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().phase = 1;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().phase = 2;
    Ok(())
  }
}

fn flatten(element: Box<dyn Any + Send>) -> Vec<i64> {
  let element = match element.downcast::<Vec<i64>>() {
    | Ok(group) => return *group,
    | Err(element) => element,
  };
  match element.downcast::<(i64, ())>() {
    | Ok(pair) => vec![pair.0],
    | Err(element) => vec![*element.downcast::<i64>().expect("an i64 element")],
  }
}

struct Source;

impl OutHandler for Source {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

fn stage_logic(stage: &dyn FlowStage<Mat = NotUsed>) -> StageLogic {
  supervised_logic(stage, &Attributes::none())
}

fn supervised_logic(stage: &dyn FlowStage<Mat = NotUsed>, attributes: &Attributes) -> StageLogic {
  let env = MaterializationEnv::empty();
  stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(attributes, &env)).expect("stage logic").0
}

/// The operator of a run: the logic of one stage, or a flow.
enum Operator {
  Logic(Box<StageLogic>),
  Flow(Box<Flow<i64, (i64, ()), NotUsed>>),
}

impl From<StageLogic> for Operator {
  fn from(logic: StageLogic) -> Self {
    Self::Logic(Box::new(logic))
  }
}

impl Operator {
  /// Returns the graph `Source ~> operator ~> Sink` and the index of its sink.
  fn between(self, received: &Arc<Mutex<Received>>) -> (GraphInterpreter, usize) {
    let received = received.clone();
    let operator = match self {
      | Self::Flow(flow) => return flow_between(&flow, || Source, move || Sink(received.clone())),
      | Self::Logic(logic) => *logic,
    };
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Source));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Sink(received)));
    let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
    (GraphInterpreter::new(vec![source, operator, sink], connections), 2)
  }
}

/// The configuration a run starts from: the mode and the counts its operator accepted.
struct Config {
  op_mode: u8,
  param_n: usize,
  param_step: usize,
  budget: i64,
}

impl Config {
  fn operator(&self) -> Operator {
    let n = self.param_n;
    let budget = usize::try_from(self.budget).expect("a non-negative count");
    let flow = FlowWithContext::<i64, i64, ()>::as_source_with_context(|_| ());
    let logic = match self.op_mode {
      | 0 => stage_logic(&GroupedWeightedStage::<i64>::try_new(n as i64, |_| 1).expect("a positive minimum")),
      | 1 => stage_logic(&GroupedAdjacentByWeightedStage::new(|e: &i64| e / KEY_SPAN, n as u64, |_| 1)),
      | 2 => stage_logic(&SlidingStage::<i64>::new(n, self.param_step)),
      | 3 => return Operator::Flow(Box::new(flow.limit_weighted(self.budget, |cost| *cost).as_flow())),
      | 4 => return Operator::Flow(Box::new(flow.take(budget).as_flow())),
      | 5 => return Operator::Flow(Box::new(flow.drop(budget).as_flow())),
      | 6 => stage_logic(&IntersperseStage::new(Some(START), INJECT, Some(END))),
      | mode => panic!("unknown opMode {mode}"),
    };
    logic.into()
  }

  /// Builds the mode's operator with `paramN = 0`; the operator rejects it with an error or a panic.
  fn accepts_zero(&self) -> bool {
    let step = self.param_step;
    let build: fn(usize) = match self.op_mode {
      | 0 => return GroupedWeightedStage::<i64>::try_new(0, |_| 1).is_ok(),
      | 1 => |_| drop(GroupedAdjacentByWeightedStage::new(|e: &i64| *e, 0, |_| 1)),
      | 2 => |step| drop(SlidingStage::<i64>::new(0, step)),
      | mode => panic!("opMode {mode} has no window size"),
    };
    catch_unwind(move || build(step)).is_ok()
  }
}

struct Replay {
  graph: GraphInterpreter,
  received: Arc<Mutex<Received>>,
  config: Config,
  initial: Row,
  pushed: Vec<i64>,
  key: i64,
  push_emitted: bool,
  before_complete: Option<(usize, usize)>,
}

impl Replay {
  fn new(initial: &Row) -> Self {
    let seeded = initial.emitted_count + initial.dropped_count;
    let budget = if initial.op_mode >= 3 { initial.limit_left + seeded as i64 } else { initial.limit_left };
    let config = Config { op_mode: initial.op_mode, param_n: initial.param_n, param_step: initial.param_step, budget };
    let operator = config.operator();
    let mut replay = Self::wired(initial, config, operator);
    for _ in 0..seeded {
      replay.push(1);
    }
    replay
  }

  fn wired(initial: &Row, config: Config, operator: impl Into<Operator>) -> Self {
    let received = Arc::new(Mutex::new(Received::default()));
    let (mut graph, sink) = operator.into().between(&received);
    graph.init();
    graph.with_stage_context(sink, |cx| cx.pull(IN).unwrap()).unwrap();
    graph.execute(100);
    Self {
      graph,
      received,
      config,
      initial: initial.clone(),
      pushed: Vec::new(),
      key: 0,
      push_emitted: false,
      before_complete: None,
    }
  }

  fn emitted(&self) -> usize {
    self.received.lock().unwrap().emissions.len()
  }

  /// Pushes `element` unless the operator already cancelled upstream; the operator must have
  /// pulled otherwise.
  fn push(&mut self, element: i64) {
    let before = self.emitted();
    self.pushed.push(element);
    let pushed = self.graph.with_stage_context(0, |cx| {
      if cx.is_closed_out(OUT) {
        return false;
      }
      cx.push(OUT, element).expect("the operator pulled upstream");
      true
    });
    if pushed == Some(true) {
      self.graph.execute(100);
    }
    self.push_emitted = self.emitted() > before;
  }

  fn push_next(&mut self) {
    let element = self.key * KEY_SPAN + self.pushed.len() as i64 + 1;
    self.push(element);
  }

  fn complete(&mut self) {
    self.before_complete = Some((self.buf_len(), self.emitted()));
    self.graph.with_stage_context(0, |cx| cx.complete(OUT));
    self.graph.execute(100);
  }

  fn apply(&mut self, previous: &Row, row: &Row) {
    match row.action.as_str() {
      | "gwPush"
      | "gaPushSameOrOverflow"
      | "slidingPush"
      | "takePush"
      | "dropPush"
      | "interspersePush"
      | "bugLimitAllowsExceedingMax"
      | "bugTakeEmitsExtra" => self.push_next(),
      | "gaPushNewKey" => {
        self.key += 1;
        self.push_next();
      },
      | "limitPush" => self.push(previous.limit_left - row.limit_left),
      | "gwComplete" | "gaComplete" | "slidingComplete" | "intersperseComplete" | "bugIntersperseDropsDelimiters" => {
        self.complete()
      },
      | "bugGroupedFailsToFlushAtThreshold" | "bugGroupedAdjacentExceedsMax" => {
        (previous.buf_len..row.buf_len).for_each(|_| self.push_next())
      },
      | "bugSlidingFlushesWhenStepGtN" => {
        (previous.buf_len..row.pre_complete_buf_len).for_each(|_| self.push_next());
        self.complete();
      },
      | "bugAcceptZeroConfig" => {
        if self.config.accepts_zero() {
          self.config.param_n = 0;
        }
      },
      | action => panic!("no stimulus for {action}"),
    }
  }

  fn pending(&self) -> usize {
    let received = self.received.lock().unwrap();
    self.pushed.len() - received.emissions.iter().map(Vec::len).sum::<usize>()
  }

  fn buf_len(&self) -> usize {
    match self.config.op_mode {
      | 0 | 1 => self.pending(),
      | 2 => {
        let received = self.received.lock().unwrap();
        if received.phase != 0 {
          return 0;
        }
        let pushed = self.pushed.len() as i64;
        let Some(first) = received.emissions.last().map(|window| window[0]) else { return self.pushed.len() };
        let from = if self.push_emitted { first } else { first + self.config.param_step as i64 };
        usize::try_from(pushed - from + 1).unwrap_or(0)
      },
      | _ => self.initial.buf_len,
    }
  }

  fn observe(&self) -> Row {
    let received = self.received.lock().unwrap();
    let (phase, emitted) = (received.phase, received.emissions.len());
    let inputs = received.emissions.iter().flatten().filter(|value| **value > 0).count();
    let emitted_costs: i64 = received.emissions.iter().flatten().sum();
    drop(received);
    let initial = &self.initial;
    let mut row = Row { action: String::new(), phase, emitted_count: emitted, ..initial.clone() };
    row.op_mode = self.config.op_mode;
    row.param_n = self.config.param_n;
    row.param_step = self.config.param_step;
    match self.config.op_mode {
      | 0 | 1 => row.cur_weight = self.pending(),
      | 3 => {
        let rejected = if phase == 2 { *self.pushed.last().expect("a rejected element") } else { 0 };
        row.limit_left = self.config.budget - emitted_costs - rejected;
      },
      | 4 => row.limit_left = self.config.budget - emitted as i64,
      | 5 => {
        row.dropped_count = self.pushed.len() - emitted;
        row.limit_left = self.config.budget - row.dropped_count as i64;
      },
      | 6 => {
        row.intersperse_input_count = inputs;
        row.intersperse_state = if phase == 1 { 2 } else { u8::from(inputs > 0) };
      },
      | _ => {},
    }
    if self.config.op_mode <= 2 {
      row.buf_len = self.buf_len();
      if let Some((buf_len, emitted_before)) = self.before_complete {
        row.pre_complete_buf_len = buf_len;
        row.flushed_on_complete = emitted > emitted_before;
      }
    }
    row
  }
}

/// The first step and spec field whose observed value differs from the trace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Mismatch {
  step: usize,
  field: &'static str,
}

fn compare(step: usize, observed: &Row, row: &Row) -> Result<(), Mismatch> {
  let fields: [(&'static str, bool); 13] = [
    ("phase", observed.phase == row.phase),
    ("emittedCount", observed.emitted_count == row.emitted_count),
    ("droppedCount", observed.dropped_count == row.dropped_count),
    ("curWeight", observed.cur_weight == row.cur_weight),
    ("bufLen", observed.buf_len == row.buf_len),
    ("limitLeft", observed.limit_left == row.limit_left),
    ("preCompleteBufLen", observed.pre_complete_buf_len == row.pre_complete_buf_len),
    ("flushedOnComplete", observed.flushed_on_complete == row.flushed_on_complete),
    ("intersperseState", observed.intersperse_state == row.intersperse_state),
    ("intersperseInputCount", observed.intersperse_input_count == row.intersperse_input_count),
    ("opMode", observed.op_mode == row.op_mode),
    ("paramN", observed.param_n == row.param_n),
    ("paramStep", observed.param_step == row.param_step),
  ];
  match fields.into_iter().find(|(_, same)| !same) {
    | Some((field, _)) => Err(Mismatch { step, field }),
    | None => Ok(()),
  }
}

fn replay_run(rows: &[Row]) -> Result<(), Mismatch> {
  let mut replay = Replay::new(&rows[0]);
  compare(0, &replay.observe(), &rows[0])?;
  for (step, pair) in rows.windows(2).enumerate() {
    replay.apply(&pair[0], &pair[1]);
    compare(step + 1, &replay.observe(), &pair[1])?;
  }
  Ok(())
}

fn traces(json: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(json).expect("decode window_limit_ops traces")
}

#[test]
fn window_limit_ops_runs_replay() {
  let runs = traces(include_str!("window_limit_ops_traces.json"));
  assert_eq!(runs.len(), 7);
  for (run, rows) in &runs {
    replay_run(rows).unwrap_or_else(|mismatch| panic!("{run}: {mismatch:?}"));
  }
}

const EXPECTED_REJECTIONS: [(&str, Mismatch); 9] = [
  ("bugAcceptZeroConfigTest", Mismatch { step: 1, field: "paramN" }),
  ("bugGroupedFailsToFlushAtThresholdTest", Mismatch { step: 1, field: "emittedCount" }),
  ("bugGroupedAdjacentExceedsMaxTest", Mismatch { step: 1, field: "emittedCount" }),
  ("bugSlidingFlushesWhenStepGtNTest", Mismatch { step: 1, field: "flushedOnComplete" }),
  ("bugLimitAllowsExceedingMaxTest", Mismatch { step: 1, field: "phase" }),
  ("bugTakeEmitsExtraTest", Mismatch { step: 0, field: "phase" }),
  ("bugIntersperseDropsDelimitersTest", Mismatch { step: 1, field: "emittedCount" }),
  ("takeCompletesOnNthTest", Mismatch { step: 2, field: "phase" }),
  ("dropTest", Mismatch { step: 1, field: "emittedCount" }),
];

#[test]
fn window_limit_ops_rejects_broken_modes() {
  let mut rejected = 0;
  for fixture in [
    include_str!("window_limit_ops_bug_runs_traces.json"),
    include_str!("window_limit_ops_late_take_traces.json"),
    include_str!("window_limit_ops_early_drop_traces.json"),
  ] {
    for (run, rows) in &traces(fixture) {
      let expected = EXPECTED_REJECTIONS
        .iter()
        .find(|(name, _)| name == run)
        .map(|(_, mismatch)| *mismatch)
        .unwrap_or_else(|| panic!("{run}: no expected rejection recorded"));
      assert_eq!(replay_run(rows).err(), Some(expected), "{run}: the broken trace must fail on its own step and field");
      rejected += 1;
    }
  }
  assert_eq!(rejected, EXPECTED_REJECTIONS.len());
}

/// Pushes `inputs` into `operator`, completes upstream and returns what the downstream received
/// with its final phase, for the Pekko spec cases the witness runs do not reach.
fn run_operator(operator: impl Into<Operator>, op_mode: u8, param_n: usize, inputs: &[i64]) -> (Vec<Vec<i64>>, u8) {
  let mut replay = fresh_replay(operator, op_mode, param_n);
  inputs.iter().for_each(|input| replay.push(*input));
  replay.complete();
  let received = replay.received.lock().unwrap();
  (received.emissions.clone(), received.phase)
}

fn fresh_replay(operator: impl Into<Operator>, op_mode: u8, param_n: usize) -> Replay {
  let fresh = Row {
    action: String::from("all"),
    op_mode,
    phase: 0,
    param_n,
    param_step: 1,
    cur_weight: 0,
    buf_len: 0,
    limit_left: 0,
    emitted_count: 0,
    dropped_count: 0,
    pre_complete_buf_len: 0,
    flushed_on_complete: false,
    intersperse_state: 0,
    intersperse_input_count: 0,
  };
  Replay::wired(&fresh, Config { op_mode, param_n, param_step: 1, budget: 0 }, operator)
}

fn run_to_completion(op_mode: u8, param_n: usize, param_step: usize, inputs: &[i64]) -> Vec<Vec<i64>> {
  let operator = Config { op_mode, param_n, param_step, budget: 0 }.operator();
  let (emissions, phase) = run_operator(operator, op_mode, param_n, inputs);
  assert_eq!(phase, 1);
  emissions
}

#[test]
fn sliding_behaves_like_collection_sliding() {
  assert_eq!(run_to_completion(2, 3, 1, &[1, 2, 3, 4]), [vec![1, 2, 3], vec![2, 3, 4]]);
  assert_eq!(run_to_completion(2, 2, 2, &[1, 2, 3, 4, 5]), [vec![1, 2], vec![3, 4], vec![5]]);
  assert_eq!(run_to_completion(2, 2, 3, &[1, 2, 3, 4, 5, 6, 7]), [vec![1, 2], vec![4, 5], vec![7]]);
  assert!(run_to_completion(2, 2, 3, &[]).is_empty());
}

#[test]
fn grouped_adjacent_by_weighted_limits_the_chunk_size() {
  assert_eq!(run_to_completion(1, 2, 1, &[1, 2, 3, 4, 5]), [vec![1, 2], vec![3, 4], vec![5]]);
  assert_eq!(run_to_completion(1, 3, 1, &[1, 2, 101, 201, 202]), [vec![1, 2], vec![101], vec![201, 202]]);
}

#[test]
fn intersperse_surrounds_elements_and_empty_streams() {
  let flat = |groups: Vec<Vec<i64>>| groups.concat();
  assert_eq!(flat(run_to_completion(6, 2, 1, &[1, 2, 3])), [START, 1, INJECT, 2, INJECT, 3, END]);
  assert_eq!(flat(run_to_completion(6, 2, 1, &[])), [START, END]);
}

#[test]
fn grouped_adjacent_by_weighted_supervises_the_key_function() {
  let failing_key =
    || GroupedAdjacentByWeightedStage::new(|e: &i64| if *e == 3 { panic!("key of 3") } else { 0 }, 10, |_| 1);
  let with = |decider| {
    let attributes = Attributes::supervision_strategy(decider);
    run_operator(supervised_logic(&failing_key(), &attributes), 1, 10, &[1, 2, 3, 4])
  };
  assert_eq!(with(SupervisionDecider::resuming()), (vec![vec![1, 2, 4]], 1));
  assert_eq!(with(SupervisionDecider::restarting()), (vec![vec![4]], 1));
  assert_eq!(run_operator(stage_logic(&failing_key()), 1, 10, &[1, 2, 3, 4]), (vec![], 2));
}

#[test]
fn grouped_adjacent_by_weighted_emits_a_heavy_element_alone_at_once() {
  let stage = GroupedAdjacentByWeightedStage::new(|_: &i64| 0, 3, |e: &i64| *e as u64);
  let mut replay = fresh_replay(stage_logic(&stage), 1, 3);
  let received = |replay: &Replay| replay.received.lock().unwrap().emissions.clone();
  replay.push(3);
  assert_eq!(received(&replay), [vec![3]]);
  replay.push(1);
  replay.push(5);
  assert_eq!(received(&replay), [vec![3], vec![1], vec![5]]);
  replay.push(0);
  replay.complete();
  assert_eq!(received(&replay), [vec![3], vec![1], vec![5], vec![0]]);
}
