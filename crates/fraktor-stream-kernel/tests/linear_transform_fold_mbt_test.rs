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

//! Replay the linear operator witnesses on a live three-stage interpreter.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    attributes::Attributes,
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    operators::{AccumulateStage, FlowStage},
    shape::{InletId, OutletId},
    stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
    supervision::SupervisionDecider,
  },
};
use serde::Deserialize;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  op_mode: u8,
  phase: u8,
  in_count: usize,
  out_count: usize,
  emitted_zero: bool,
  has_acc: bool,
  pull_pending: bool,
  stateful_tail_emitted: bool,
  skipped_pull_on_miss: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: State,
}

type Traces = BTreeMap<String, Vec<Row>>;

#[derive(Default)]
struct Signals {
  values: Vec<i32>,
  phase: u8,
  error: Option<String>,
}

struct Sink {
  signals: Arc<Mutex<Signals>>,
  contextual: bool,
  auto_pull: bool,
}

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value = if self.contextual { cx.grab::<(i32, ())>(IN)?.0 } else { cx.grab::<i32>(IN)? };
    self.signals.lock().unwrap().values.push(value);
    if self.auto_pull {
      cx.pull(IN).map_err(StreamError::from_protocol)
    } else {
      Ok(())
    }
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.signals.lock().unwrap().phase = 1;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let mut signals = self.signals.lock().unwrap();
    signals.error = Some(error.to_string());
    signals.phase = 2;
    Ok(())
  }
}

struct Source;

impl OutHandler for Source {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

fn operator(mode: u8, early: bool) -> StageLogic {
  let flow = FlowWithContext::<i32, i32, ()>::as_source_with_context(|_| ());
  let matched = |n: i32| (n > 0).then_some(n * 10);
  let add = |a: &i32, b: i32| a + b;
  let stage = match mode {
    | 0 => return flow.collect(matched).build_stage_logic(0, 1),
    | 1 => return flow.collect_first(matched).build_stage_logic(0, 1),
    | 2 => return flow.collect_while(matched).build_stage_logic(0, 1),
    | 3 => AccumulateStage::scan(0, add),
    | 4 if early => AccumulateStage::fold_while(0, |sum| *sum < 5, add),
    | 4 => AccumulateStage::fold(0, add),
    | 5 => AccumulateStage::reduce(add),
    | 6 => AccumulateStage::stateful_map(|| 0, |sum: &i32, n: i32| (sum + n, sum + n), |sum| Some(-sum)),
    | _ => panic!("unknown mode {mode}"),
  };
  let attrs = Attributes::none();
  let env = MaterializationEnv::empty();
  stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attrs, &env)).unwrap().0
}

struct Probe {
  graph: GraphInterpreter,
  signals: Arc<Mutex<Signals>>,
  inputs: usize,
  mode: u8,
}

impl Probe {
  fn new(mode: u8, early: bool) -> Self {
    Self::with_logic(mode, operator(mode, early), true)
  }

  fn with_logic(mode: u8, logic: StageLogic, auto_pull: bool) -> Self {
    let signals = Arc::new(Mutex::new(Signals::default()));
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Source));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Sink { signals: signals.clone(), contextual: mode < 3, auto_pull }));
    let mut graph = GraphInterpreter::new(
      vec![source, logic, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    graph.init();
    Self { graph, signals, inputs: 0, mode }
  }

  fn drive(&mut self, action: &str) {
    match action {
      | "start(3)" | "idle" => {},
      | "scanEmitZero" | "bugScanSkipsZero" => self.request(),
      | "start(0)" | "start(1)" | "start(2)" | "start(4)" | "start(5)" | "start(6)" => self.request(),
      | "transformStep(false)" | "collectWhileMiss" | "bugFilterMissSkipsPull" => self.push(-1),
      | "transformStep(true)" | "collectFirstMatch" | "bugCollectFirstEmitsTwice" => self.push(2),
      | "scanStep" | "foldStep" | "foldStop" | "reduceStep" | "statefulMapStep" => {
        self.push(if self.inputs == 0 { 2 } else { 3 });
      },
      | "finish"
      | "foldComplete"
      | "reduceComplete"
      | "statefulMapComplete"
      | "bugFoldCompletesWithoutOutput"
      | "bugReduceCompletesEmpty"
      | "bugStatefulMapDropsOnCompleteTail" => {
        self.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
      },
      | _ => panic!("unknown action {action}"),
    }
    self.graph.execute(100);
    assert!(!self.graph.is_suspended());
  }

  fn request(&mut self) {
    self.graph.with_stage_context(2, |cx| cx.pull(IN).unwrap()).unwrap();
  }

  fn push(&mut self, n: i32) {
    self.graph.with_stage_context(0, |cx| cx.push(OUT, n).unwrap()).unwrap();
    self.inputs += 1;
  }

  fn observe(&mut self, action: &str) -> State {
    let pull_pending = self.graph.with_stage_context(0, |cx| cx.is_available_out(OUT)).unwrap_or(false);
    let signals = self.signals.lock().unwrap();
    let in_count = self.inputs;
    let out_count = signals.values.len();
    let emitted_zero = self.mode == 3 && signals.values.first() == Some(&0);
    State {
      op_mode: self.mode,
      phase: signals.phase,
      in_count,
      out_count,
      emitted_zero,
      has_acc: match self.mode {
        | 3 => emitted_zero,
        | 4 => in_count > 0 || out_count > 0,
        | 5 | 6 => in_count > 0,
        | _ => false,
      },
      pull_pending,
      stateful_tail_emitted: self.mode == 6 && signals.values.last().is_some_and(|n| *n < 0),
      skipped_pull_on_miss: matches!(action, "transformStep(false)" | "bugFilterMissSkipsPull") && !pull_pending,
    }
  }
}

fn replay(rows: &[Row]) -> Option<(usize, State)> {
  let mode = rows[0].action.strip_prefix("start(").unwrap().strip_suffix(')').unwrap().parse().unwrap();
  let early = rows.iter().any(|r| r.action == "foldStop");
  let mut probe = Probe::new(mode, early);
  for (index, row) in rows.iter().enumerate() {
    probe.drive(&row.action);
    let actual = probe.observe(&row.action);
    if actual != row.state {
      return Some((index, actual));
    }
    if actual.phase != 0 {
      assert!(probe.graph.port_state(0).in_closed, "upstream still open at {index}");
    }
    if matches!(mode, 4 | 5) && actual.phase == 0 && actual.in_count > 0 {
      // Observe the private accumulator by completing a separate materialization at this prefix.
      let mut prefix = Probe::new(mode, early);
      for step in &rows[..=index] {
        prefix.drive(&step.action);
      }
      prefix.drive("finish");
      let signals = prefix.signals.lock().unwrap();
      assert_eq!(signals.phase, 1);
      assert_eq!(signals.values, [if actual.in_count == 1 { 2 } else { 5 }]);
    }
    let values = probe.signals.lock().unwrap();
    if actual.phase == 2 {
      assert!(values.error.as_deref().unwrap().contains("reduce over empty stream"));
    }
    let expected: &[i32] = match mode {
      | 0..=2 => &[20],
      | 3 => &[0, 2, 5],
      | 4 if actual.in_count == 0 => &[0],
      | 4 | 5 => &[5],
      | 6 if actual.phase == 1 && actual.in_count == 1 => &[2, -2],
      | 6 => &[2, 5, -5],
      | _ => panic!("unexpected mode {mode}"),
    };
    assert_eq!(values.values, expected[..actual.out_count], "step {index}");
  }
  None
}

#[test]
fn linear_transform_fold_runs_replay() {
  let traces: Traces = serde_json::from_str(include_str!("linear_transform_fold_traces.json")).unwrap();
  assert_eq!(traces.len(), 12);
  for (name, rows) in traces {
    assert_eq!(replay(&rows), None, "{name}");
  }
}

#[test]
fn linear_transform_fold_rejects_broken_modes() {
  let traces: Traces = serde_json::from_str(include_str!("linear_transform_fold_defects_traces.json")).unwrap();
  assert_eq!(traces.len(), 6);
  for (name, index, action) in [
    ("bugFilterMissSkipsPullTest", 1, "bugFilterMissSkipsPull"),
    ("bugCollectFirstEmitsTwiceTest", 1, "bugCollectFirstEmitsTwice"),
    ("bugScanSkipsZeroTest", 1, "bugScanSkipsZero"),
    ("bugFoldCompletesWithoutOutputTest", 1, "bugFoldCompletesWithoutOutput"),
    ("bugReduceCompletesEmptyTest", 1, "bugReduceCompletesEmpty"),
    ("bugStatefulMapDropsOnCompleteTailTest", 2, "bugStatefulMapDropsOnCompleteTail"),
  ] {
    let rows = &traces[name];
    let (first, actual) = replay(rows).expect("mutant survived");
    assert_eq!(first, index, "{name}");
    assert_eq!(rows[first].action, action);
    let mut corrected = rows[first].state.clone();
    match action {
      | "bugFilterMissSkipsPull" => {
        corrected.pull_pending = true;
        corrected.skipped_pull_on_miss = false;
      },
      | "bugCollectFirstEmitsTwice" => {
        corrected.phase = 1;
        corrected.in_count = 1;
        corrected.out_count = 1;
        corrected.pull_pending = false;
      },
      | "bugScanSkipsZero" => {
        corrected.in_count = 0;
        corrected.emitted_zero = true;
      },
      | "bugFoldCompletesWithoutOutput" => {
        corrected.out_count = 1;
        corrected.has_acc = true;
      },
      | "bugReduceCompletesEmpty" => corrected.phase = 2,
      | "bugStatefulMapDropsOnCompleteTail" => {
        corrected.out_count = 2;
        corrected.stateful_tail_emitted = true;
      },
      | _ => panic!("unknown defect {action}"),
    }
    assert_eq!(actual, corrected, "{name}");
  }
}

#[test]
fn empty_upstream_waits_for_demand_before_scan_seed_or_fold_result() {
  for mode in [3, 4] {
    let mut probe = Probe::new(mode, false);
    probe.drive("finish");
    let waiting = probe.observe("finish");
    assert_eq!((waiting.phase, waiting.out_count), (0, 0));
    probe.request();
    probe.graph.execute(100);
    let signals = probe.signals.lock().unwrap();
    assert_eq!(signals.values, [0]);
    assert_eq!(signals.phase, 1);
  }
}

fn tracked_map(closed: Arc<Mutex<Vec<i32>>>) -> AccumulateStage<i32, i32> {
  AccumulateStage::stateful_map(
    || 0,
    |sum, n| {
      assert_ne!(n, -1, "update failed");
      (sum + n, sum + n)
    },
    move |sum| {
      closed.lock().unwrap().push(sum);
      Some(-sum)
    },
  )
}

fn materialize(mode: u8, stage: &AccumulateStage<i32, i32>, decider: SupervisionDecider, auto_pull: bool) -> Probe {
  let attrs = Attributes::supervision_strategy(decider);
  let env = MaterializationEnv::empty();
  let (logic, _) = stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attrs, &env)).unwrap();
  let mut probe = Probe::with_logic(mode, logic, auto_pull);
  probe.request();
  probe.graph.execute(100);
  probe
}

#[test]
fn simultaneous_materializations_close_independent_states_once_on_cancel_and_finish() {
  let closed = Arc::new(Mutex::new(vec![]));
  let stage = tracked_map(closed.clone());
  let mut first = materialize(6, &stage, SupervisionDecider::stopping(), true);
  let mut second = materialize(6, &stage, SupervisionDecider::stopping(), true);
  first.drive("statefulMapStep");
  second.push(7);
  second.graph.execute(100);
  first.graph.with_stage_context(2, |cx| cx.cancel(IN, None)).unwrap();
  first.graph.execute(100);
  assert!(first.graph.port_state(0).in_closed);
  assert_eq!(first.signals.lock().unwrap().values, [2]);
  assert_eq!(*closed.lock().unwrap(), [2]);
  second.drive("finish");
  assert_eq!(second.signals.lock().unwrap().values, [7, -7]);
  assert_eq!(second.observe("finish").phase, 1);
  drop((first, second));
  assert_eq!(*closed.lock().unwrap(), [2, 7]);
}

#[test]
fn upstream_failure_waits_for_tail_demand_or_discards_tail_on_cancel() {
  for cancel in [false, true] {
    let closed = Arc::new(Mutex::new(vec![]));
    let mut probe = materialize(6, &tracked_map(closed.clone()), SupervisionDecider::stopping(), false);
    probe.drive("statefulMapStep");
    probe.graph.with_stage_context(0, |cx| cx.fail(OUT, StreamError::from_message("outer failed"))).unwrap();
    probe.graph.execute(100);
    assert_eq!(*closed.lock().unwrap(), [2]);
    assert_eq!(probe.observe("idle").phase, 0);
    assert_eq!(probe.signals.lock().unwrap().values, [2]);
    if cancel {
      probe.graph.with_stage_context(2, |cx| cx.cancel(IN, None)).unwrap();
    } else {
      probe.request();
    }
    probe.graph.execute(100);
    let signals = probe.signals.lock().unwrap();
    if cancel {
      assert_eq!(signals.values, [2]);
      assert_eq!(signals.phase, 0);
    } else {
      assert_eq!(signals.values, [2, -2]);
      assert_eq!(signals.phase, 2);
      assert!(signals.error.as_deref().unwrap().contains("outer failed"));
    }
    assert_eq!(*closed.lock().unwrap(), [2]);
  }
}

#[test]
fn failed_update_resumes_with_old_state_or_closes_it_before_restart() {
  for restart in [false, true] {
    let closed = Arc::new(Mutex::new(vec![]));
    let decider = if restart { SupervisionDecider::restarting() } else { SupervisionDecider::resuming() };
    let mut probe = materialize(6, &tracked_map(closed.clone()), decider, true);
    probe.drive("statefulMapStep");
    probe.push(-1);
    probe.graph.execute(100);
    assert_eq!(closed.lock().unwrap().len(), usize::from(restart));
    assert!(probe.observe("idle").pull_pending);
    probe.drive("statefulMapStep");
    probe.drive("finish");
    let signals = probe.signals.lock().unwrap();
    assert_eq!(signals.phase, 1);
    if restart {
      assert_eq!(signals.values, [2, -2, 3, -3]);
      assert_eq!(*closed.lock().unwrap(), [2, 3]);
    } else {
      assert_eq!(signals.values, [2, 5, -5]);
      assert_eq!(*closed.lock().unwrap(), [5]);
    }
  }
}

#[test]
fn stopping_on_update_failure_emits_tail_and_cancels_input() {
  let closed = Arc::new(Mutex::new(vec![]));
  let mut probe = materialize(6, &tracked_map(closed.clone()), SupervisionDecider::stopping(), true);
  probe.drive("statefulMapStep");
  probe.push(-1);
  probe.graph.execute(100);
  assert!(probe.graph.port_state(0).in_closed);
  let signals = probe.signals.lock().unwrap();
  assert_eq!(signals.phase, 2);
  assert_eq!(signals.values, [2, -2]);
  assert_eq!(*closed.lock().unwrap(), [2]);
}

#[test]
fn dropping_a_running_materialization_closes_its_last_state_once() {
  let closed = Arc::new(Mutex::new(vec![]));
  let mut probe = materialize(6, &tracked_map(closed.clone()), SupervisionDecider::stopping(), false);
  probe.drive("statefulMapStep");
  drop(probe.graph);
  assert_eq!(*closed.lock().unwrap(), [2]);
  assert_eq!(probe.signals.lock().unwrap().values, [2]);
}

#[test]
fn restarted_scan_emits_a_new_seed_and_restarted_fold_discards_prior_inputs() {
  let add = |sum: &i32, n: i32| {
    assert_ne!(n, -1, "update failed");
    sum + n
  };
  for (mode, stage, expected) in [
    (3, AccumulateStage::scan(10, add), vec![10, 12, 10, 13]),
    (4, AccumulateStage::fold(10, add), vec![13]),
    (5, AccumulateStage::reduce(add), vec![3]),
  ] {
    let mut probe = materialize(mode, &stage, SupervisionDecider::restarting(), true);
    for input in [2, -1, 3] {
      probe.push(input);
      probe.graph.execute(100);
    }
    probe.drive("finish");
    let signals = probe.signals.lock().unwrap();
    assert_eq!(signals.values, expected);
    assert_eq!(signals.phase, 1);
  }
}
