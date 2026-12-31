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

//! Replays Quint traversal compilation and materialized-value evaluation.

extern crate fraktor_actor;

mod support {
  mod stream_mbt;
  mod test_system;

  pub(super) use stream_mbt::{load, mismatch};
  pub(super) use test_system::TestSystem;
}

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_domain::traversal::KeepKind;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  materializer::StreamMaterializer,
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  traversal::{MatValue, NotUsed, TraversalBuilder, TraversalStep},
};
use serde::Deserialize;
use support::{load, mismatch, TestSystem};

struct Idle;

impl InHandler for Idle {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl OutHandler for Idle {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// The logic of a stage that neither pulls nor pushes.
fn idle_logic(ins: Vec<usize>, outs: Vec<usize>) -> StageLogic {
  let (inlets, outlets) = (ins.len(), outs.len());
  let mut logic = StageLogic::new(ins, outs);
  (0..inlets).for_each(|index| logic.set_in_handler(index, Box::new(Idle)));
  (0..outlets).for_each(|index| logic.set_out_handler(index, Box::new(Idle)));
  logic
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Action {
  CreateBuilder,
  RejectIncomplete,
  WireOut,
  RewireFirst,
  CompleteTraversal,
  AppendSecond,
  KeepLeft,
  KeepRight,
  KeepBoth,
  KeepNone,
  AppendTransform,
  WrapAsyncIsland,
  MaterializePlan,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Instruction {
  Atomic,
  PushAttributes,
  EnterIsland,
  ExitIsland,
  PopAttributes,
  Transform,
  Compose,
  Pop,
  PushNotUsed,
}

impl From<&TraversalStep> for Instruction {
  fn from(step: &TraversalStep) -> Self {
    match step {
      | TraversalStep::MaterializeAtomic { .. } => Self::Atomic,
      | TraversalStep::MaterializeSource(_) | TraversalStep::MaterializeSink(_) => {
        panic!("the spec builds stages only: {step:?}")
      },
      | TraversalStep::PushAttributes(_) => Self::PushAttributes,
      | TraversalStep::EnterIsland(_) => Self::EnterIsland,
      | TraversalStep::ExitIsland => Self::ExitIsland,
      | TraversalStep::PopAttributes => Self::PopAttributes,
      | TraversalStep::Transform(_) => Self::Transform,
      | TraversalStep::Compose { .. } => Self::Compose,
      | TraversalStep::Pop => Self::Pop,
      | TraversalStep::PushNotUsed => Self::PushNotUsed,
    }
  }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Snapshot {
  state: State,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct State {
  unwired_outs: usize,
  complete: bool,
  acquire_error: bool,
  linear_default_offset: isize,
  rewired_first_to: bool,
  first_atomic_offset: isize,
  wires: Vec<usize>,
  ops: Vec<Instruction>,
  materialized: bool,
  materialization_error: bool,
  result: Vec<i32>,
  transform_hits: usize,
  atomic_name: String,
}

struct Harness {
  builder: TraversalBuilder,
  next_wire: usize,
  acquire_error: bool,
  result: Option<Result<Vec<i32>, StreamError>>,
  transform_hits: Arc<AtomicUsize>,
  atomic_name: Arc<Mutex<String>>,
}

impl Harness {
  fn new() -> Self {
    let atomic_name = Arc::new(Mutex::new(String::new()));
    let name_probe = atomic_name.clone();
    let builder = TraversalBuilder::atomic(1, 1, 2, move |ins, outs, cx| {
      *name_probe.lock().unwrap() = cx.inherited().name_lifted().unwrap_or_default();
      Ok((idle_logic(ins, outs), MatValue::new(1_i32)))
    });
    Self { builder, next_wire: 0, acquire_error: false, result: None, transform_hits: Arc::default(), atomic_name }
  }

  fn apply(&mut self, action: Action) -> Snapshot {
    match action {
      | Action::CreateBuilder => *self = Self::new(),
      | Action::RejectIncomplete => self.acquire_error = self.builder.build_traversal().is_err(),
      | Action::WireOut => {
        self.builder.wire_out(self.next_wire, self.next_wire + 1).expect("wire next output");
        self.next_wire += 1;
      },
      | Action::RewireFirst => self.builder.rewire_first_to(1).expect("rewire first atomic"),
      | Action::CompleteTraversal => self.builder.complete().expect("complete traversal"),
      | Action::AppendSecond => {
        self.builder.push_atomic(2, 2, 0, |ins, outs, _| Ok((idle_logic(ins, outs), MatValue::new(2_i32))))
      },
      | Action::KeepLeft => self.builder.add_mat_compose(KeepKind::Left),
      | Action::KeepRight => self.builder.add_mat_compose(KeepKind::Right),
      | Action::KeepBoth => self.builder.add_mat_compose(KeepKind::Both),
      | Action::KeepNone => self.builder.add_mat_compose(KeepKind::None),
      | Action::AppendTransform => {
        let hits = self.transform_hits.clone();
        self.builder.transform_mat(move |value| {
          hits.fetch_add(1, Ordering::SeqCst);
          let n = value.downcast::<i32>().map_err(|_| StreamError::from_message("expected scalar transform input"))?;
          Ok(MatValue::new(n + 100))
        });
      },
      | Action::WrapAsyncIsland => {
        self.builder.set_attributes(Attributes::async_boundary().and(&Attributes::name("island")))
      },
      | Action::MaterializePlan => {
        let traversal = self.builder.build_traversal().expect("completed traversal");
        let (_system, supervisor) = TestSystem::start("TraversalBuilder");
        let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
        self.result = Some(materializer.materialize_traversal(&traversal).map(materialized_values));
      },
    }
    self.observe()
  }

  fn observe(&self) -> Snapshot {
    let mut ops = Vec::new();
    let mut wires = Vec::new();
    let mut first_atomic_offset = -1;
    if self.builder.is_complete() {
      let traversal = self.builder.build_traversal().expect("completed traversal");
      ops.extend(traversal.steps().iter().map(Instruction::from));
      for (expected_out, &(out, input)) in traversal.wires().iter().enumerate() {
        assert_eq!(out, expected_out, "wired output slot");
        wires.push(input);
      }
      first_atomic_offset = traversal
        .steps()
        .iter()
        .find_map(|step| match step {
          | TraversalStep::MaterializeAtomic { input_offset, .. } => Some(*input_offset),
          | _ => None,
        })
        .expect("first atomic step");
    }
    Snapshot {
      state: State {
        unwired_outs: self.builder.unwired_outs(),
        complete: self.builder.is_complete(),
        acquire_error: self.acquire_error,
        linear_default_offset: self.builder.linear_default_offset(),
        rewired_first_to: self.builder.is_rewired_first_to(),
        first_atomic_offset,
        wires,
        ops,
        materialized: self.result.as_ref().is_some_and(Result::is_ok),
        materialization_error: self.result.as_ref().is_some_and(Result::is_err),
        result: self.result.as_ref().and_then(|result| result.as_ref().ok()).cloned().unwrap_or_default(),
        transform_hits: self.transform_hits.load(Ordering::SeqCst),
        atomic_name: self.atomic_name.lock().unwrap().clone(),
      },
    }
  }
}

fn materialized_values(value: MatValue) -> Vec<i32> {
  match value.downcast::<(MatValue, MatValue)>() {
    | Ok((left, right)) => {
      let mut values = materialized_values(left);
      values.extend(materialized_values(right));
      values
    },
    | Err(value) if value.downcast_ref::<NotUsed>().is_some() => Vec::new(),
    | Err(value) => vec![value.downcast::<i32>().expect("materialized atomic value")],
  }
}

#[test]
fn traversal_builder_runs_replay() {
  let traces = load(include_str!("traversal_builder_traces.json"));
  assert!(traces.contains_key("transformAfterKeepRightTest"), "missing scalar transform after Keep.right");
  for (run, rows) in traces {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn traversal_builder_rejects_broken_modes() {
  let traces = load(include_str!("traversal_builder_keep_left_selects_right_traces.json"));
  let rows = &traces["keepLeftTraversalReplayTest"];
  let mut harness = Harness::new();
  let diff = mismatch(rows, |action| harness.apply(action)).expect("Keep.left selecting right must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.state.result.as_slice()), (8, Action::MaterializePlan, &[1][..]));
  assert_eq!(diff.expected.state, State { result: vec![2], ..diff.actual.state });

  let traces = load(include_str!("traversal_builder_nonempty_tuple_transform_traces.json"));
  let rows = &traces["rejectSingletonTupleTransformTest"];
  let mut harness = Harness::new();
  let diff = mismatch(rows, |action| harness.apply(action)).expect("a tuple cannot supply a scalar transform");
  assert_eq!((diff.step, diff.action), (11, Action::MaterializePlan));
  assert_eq!(harness.result.unwrap().unwrap_err().to_string(), "expected scalar transform input");
  assert!(diff.actual.state.materialization_error);
  assert!(!diff.actual.state.materialized);
  assert!(diff.actual.state.result.is_empty());
  assert_eq!(diff.actual.state.transform_hits, 1);
  assert_eq!(
    diff.expected.state,
    State { materialized: true, materialization_error: false, result: vec![102], ..diff.actual.state }
  );
}
