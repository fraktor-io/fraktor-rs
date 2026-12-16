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
  sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
  },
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
  },
};
use serde::Deserialize;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  op_mode:               u8,
  phase:                 u8,
  in_count:              usize,
  out_count:             usize,
  emitted_zero:          bool,
  has_acc:               bool,
  pull_pending:          bool,
  stateful_tail_emitted: bool,
  skipped_pull_on_miss:  bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state:  State,
}

type Traces = BTreeMap<String, Vec<Row>>;

#[derive(Default)]
struct Signals {
  values: Vec<i32>,
  phase:  u8,
}

struct Sink {
  signals:    Arc<Mutex<Signals>>,
  contextual: bool,
}

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value = if self.contextual { cx.grab::<(i32, ())>(IN)?.0 } else { cx.grab::<i32>(IN)? };
    self.signals.lock().unwrap().values.push(value);
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.signals.lock().unwrap().phase = 1;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    assert!(error.to_string().contains("reduce over empty stream"));
    self.signals.lock().unwrap().phase = 2;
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
  graph:   GraphInterpreter,
  signals: Arc<Mutex<Signals>>,
  inputs:  Arc<AtomicUsize>,
  mode:    u8,
}

impl Probe {
  fn new(mode: u8, early: bool) -> Self {
    let signals = Arc::new(Mutex::new(Signals::default()));
    let inputs = Arc::new(AtomicUsize::new(0));
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Source));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Sink { signals: signals.clone(), contextual: mode < 3 }));
    let mut graph = GraphInterpreter::new(vec![source, operator(mode, early), sink], vec![
      Connection::new(Some((0, 0)), Some((1, 0))),
      Connection::new(Some((1, 0)), Some((2, 0))),
    ]);
    let count = inputs.clone();
    graph.set_push_instrumentation_hook(move |id| {
      if id == 0 {
        count.fetch_add(1, Ordering::Relaxed);
      }
    });
    graph.init();
    Self { graph, signals, inputs, mode }
  }

  fn drive(&mut self, action: &str) {
    match action {
      | "start(3)" | "idle" => {},
      | "scanEmitZero" | "bugScanSkipsZero" => self.request(),
      | s if s.starts_with("start(") => self.request(),
      | "transformStep(false)" | "collectWhileMiss" | "bugFilterMissSkipsPull" => self.push(-1),
      | "transformStep(true)" | "collectFirstMatch" | "bugCollectFirstEmitsTwice" => self.push(2),
      | "scanStep" | "foldStep" | "foldStop" | "reduceStep" | "statefulMapStep" => {
        self.push(if self.inputs.load(Ordering::Relaxed) == 0 { 2 } else { 3 });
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
  }

  fn observe(&mut self, action: &str) -> State {
    let pull_pending = self.graph.with_stage_context(0, |cx| cx.is_available_out(OUT)).unwrap_or(false);
    let signals = self.signals.lock().unwrap();
    let in_count = self.inputs.load(Ordering::Relaxed);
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
    let expected = &rows[first].state;
    let mode = actual.op_mode;
    match mode {
      | 0 => assert!(actual.pull_pending && !expected.pull_pending && expected.skipped_pull_on_miss),
      | 1 => assert_eq!((actual.phase, actual.out_count, expected.out_count), (1, 1, 2)),
      | 3 => assert!(actual.emitted_zero && !expected.emitted_zero),
      | 4 => assert_eq!((actual.out_count, expected.out_count), (1, 0)),
      | 5 => assert_eq!((actual.phase, expected.phase), (2, 1)),
      | 6 => assert!(actual.stateful_tail_emitted && !expected.stateful_tail_emitted),
      | _ => panic!("unexpected mode {mode}"),
    }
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
