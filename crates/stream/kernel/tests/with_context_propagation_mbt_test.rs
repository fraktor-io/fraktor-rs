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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/with_context_propagation_contract.qnt`
//! (`withContextCoreOpsTest`) against `FlowWithContext` stages on `GraphInterpreter` (#1893).
//!
//! Each action runs its operator on a real stage over `(element, context)` pairs whose
//! context names the element they came with; the replay derives the spec's flags from what
//! the stage emits (a context paired with another element's data is a swap).

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    shape::{InletId, OutletId},
    stage::{InHandler, OutHandler, StageContext, StageLogic},
  },
};
use serde::Deserialize;

#[derive(Deserialize)]
struct TraceRow {
  action: String,
  #[serde(flatten)]
  state: Snapshot,
}

struct Script<T>(Arc<Mutex<Vec<T>>>);

impl<T: Send + 'static> OutHandler for Script<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let next = {
      let mut script = self.0.lock().expect("script");
      if script.is_empty() {
        None
      } else {
        Some(script.remove(0))
      }
    };
    match next {
      | Some(element) => cx.push(OutletId::new(0), element).map_err(|e| StreamError::from_message(format!("{e:?}"))),
      | None => {
        cx.complete(OutletId::new(0));
        Ok(())
      },
    }
  }
}

struct Collect<T>(Arc<Mutex<Vec<T>>>);

impl<T: Send + 'static> InHandler for Collect<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: T = cx.grab(InletId::new(0))?;
    self.0.lock().expect("collect").push(element);
    cx.pull(InletId::new(0)).map_err(|e| StreamError::from_message(format!("{e:?}")))
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// Runs `flow` over `input` on an interpreter and returns what it emitted.
fn run<I: Send + 'static, O: Send + 'static, C: Send + 'static>(
  flow: FlowWithContext<I, O, C>,
  input: Vec<I>,
) -> Vec<(O, C)> {
  let script = Arc::new(Mutex::new(input));
  let output = Arc::new(Mutex::new(Vec::new()));
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Script(script)));
  let stage = flow.build_stage_logic(0, 1);
  let mut downstream = StageLogic::new(vec![1], vec![]);
  downstream.set_in_handler(0, Box::new(Collect(output.clone())));
  let mut interpreter = GraphInterpreter::new(
    vec![upstream, stage, downstream],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  interpreter.init();
  interpreter.with_stage_context(2, |cx| cx.pull(InletId::new(0))).expect("downstream").expect("pull");
  interpreter.execute(10_000);
  drop(interpreter);
  Arc::try_unwrap(output).map_err(|_| "the stages are dropped").expect("sole owner").into_inner().expect("collect")
}

fn input() -> Vec<(i32, String)> {
  (1..=4).map(|i| (i, format!("ctx-{i}"))).collect()
}

/// The state variables of the model, as the replay accumulates them from the flows it runs.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
  pair_count: i64,
  ctx_swapped: bool,
  map_concat_expanded: i64,
  map_concat_origin_ctx_kept: bool,
  grouped_elem_len: i64,
  grouped_ctx_len: i64,
  unsafe_via_paired: bool,
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  actual: Snapshot,
  expected: Snapshot,
}

fn replay_run(run_name: &str, rows: &[TraceRow]) -> Result<(), Box<Divergence>> {
  let mut m = Snapshot { map_concat_origin_ctx_kept: true, unsafe_via_paired: true, ..Snapshot::default() };
  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" => {},
      | "mapOrFilterPreserveCtx" => {
        let flow = FlowWithContext::<(i32, String), i32, String>::from_tuples().map(|i| i * 10).filter(|i| *i != 20);
        let out = run(flow, input());
        m.ctx_swapped |= out.iter().any(|(element, ctx)| *ctx != format!("ctx-{}", element / 10));
        m.pair_count += 1;
      },
      | "mapConcatDuplicateCtx" => {
        let flow = FlowWithContext::<(i32, String), i32, String>::from_tuples().map_concat(|i| vec![i, i, i]);
        let out = run(flow, input());
        m.map_concat_origin_ctx_kept &=
          out.len() == 12 && out.iter().all(|(element, ctx)| *ctx == format!("ctx-{element}"));
        m.map_concat_expanded += 1;
      },
      | "groupEmitPair" => {
        let flow = FlowWithContext::<(i32, String), i32, String>::from_tuples().take(2).grouped(2);
        let out = run(flow, input());
        let (elements, contexts) = out.into_iter().next().expect("one group");
        m.grouped_elem_len += i64::from(!elements.is_empty());
        m.grouped_ctx_len += i64::from(contexts.len() == elements.len() && !contexts.is_empty());
      },
      | "unsafeDataViaStep" => {
        let flow = FlowWithContext::<(i32, String), i32, String>::from_tuples().unsafe_data_via(|i: i32| i.to_string());
        let out = run(flow, input());
        m.unsafe_via_paired &= out.iter().all(|(element, ctx)| *ctx == format!("ctx-{element}"));
        m.pair_count += 1;
      },
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }
    if m != row.state {
      return Err(Box::new(Divergence {
        step: idx,
        action: row.action.clone(),
        actual: m,
        expected: row.state.clone(),
      }));
    }
  }
  Ok(())
}

fn first_divergence(original: &[TraceRow], mutant: &[TraceRow]) -> usize {
  original
    .iter()
    .zip(mutant)
    .position(|(original, mutant)| original.action != mutant.action || original.state != mutant.state)
    .expect("the mutant run departs from the original model")
}

#[test]
fn with_context_propagation_runs_replay_on_flow_with_context() {
  let traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("with_context_propagation_traces.json"))
      .expect("decode with_context_propagation_traces.json");
  assert_eq!(traces.len(), 1);
  for (run_name, rows) in &traces {
    if let Err(divergence) = replay_run(run_name, rows) {
      panic!("{run_name}: {divergence:?}");
    }
  }
}

#[test]
fn with_context_propagation_rejects_swap_ctx_mutant() {
  // Negative control (bugSwapCtxBetweenElements): the mutant spec swaps a context in map /
  // filter; the stage keeps every context with its element, so the replay must reject it.
  let original: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("with_context_propagation_traces.json"))
      .expect("decode with_context_propagation_traces.json");
  let mutant: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("with_context_propagation_swap_ctx_traces.json"))
      .expect("decode with_context_propagation_swap_ctx_traces.json");
  assert!(!mutant.is_empty());
  for (run_name, rows) in &mutant {
    let model = &original[run_name];
    let step = first_divergence(model, rows);
    let divergence = replay_run(run_name, rows).expect_err("the flow follows the swap_ctx mutant");
    assert_eq!((divergence.step, divergence.action.as_str()), (step, "mapOrFilterPreserveCtx"), "{run_name}");
    assert_eq!(divergence.actual, model[step].state, "{run_name}: state of the original model");
    assert_eq!(divergence.expected, rows[step].state, "{run_name}: state of the mutant");
    assert_eq!(
      divergence.actual,
      Snapshot { ctx_swapped: false, ..divergence.expected.clone() },
      "{run_name}: the flow keeps every context with its element"
    );
  }

  // Negative control (bugMismatchGroupedCtxLen): a final short group still carries as many
  // contexts as elements.
  let flow = FlowWithContext::<(i32, String), i32, String>::from_tuples().grouped(3);
  let groups = run(flow, input());
  assert_eq!(groups.len(), 2);
  assert!(groups.iter().all(|(elements, contexts)| elements.len() == contexts.len()));
}
