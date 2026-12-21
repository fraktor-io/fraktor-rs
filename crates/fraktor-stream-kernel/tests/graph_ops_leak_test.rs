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

//! `Arc` leak checks of the junction stages (#1891): captured closures and parked elements are
//! released once the stage stops, so no `Arc` cycle survives the interpreter.

extern crate fraktor_actor;

use std::sync::{Arc, Weak};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{
    junction::{Partition, WireTap},
    GraphDsl, GraphStage,
  },
  interpreter::GraphInterpreter,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const LIMIT: usize = 1_000;
const SOURCE: usize = 0;
const SINK0: usize = 2;
const SINK1: usize = 3;

#[derive(Clone)]
struct Tracked {
  _marker: Arc<()>,
}

struct IdleSource;

impl OutHandler for IdleSource {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct SourceStage;

impl GraphStage for SourceStage {
  type Shape = Outlet<Tracked>;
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

struct DroppingSink;

impl InHandler for DroppingSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<Tracked>(InletId::new(0)).map(drop)
  }
}

struct SinkStage;

impl GraphStage for SinkStage {
  type Shape = Inlet<Tracked>;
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
    logic.set_in_handler(0, Box::new(DroppingSink));
    Ok((logic, NotUsed))
  }
}

fn partition_graph(captured: Arc<()>) -> GraphInterpreter {
  let mut b = GraphDsl::new();
  let source = b.add(SourceStage);
  let partition = b.add(
    Partition::new(2, move |_: &Tracked| {
      let _keep = &captured;
      1
    })
    .unwrap(),
  );
  let sink0 = b.add(SinkStage);
  let sink1 = b.add(SinkStage);
  b.connect(source, partition.inlet()).unwrap();
  b.connect(partition.out(0), sink0).unwrap();
  b.connect(partition.out(1), sink1).unwrap();
  let closed = b.build_closed().unwrap();
  let (mut interpreter, _) = closed.materialize(&MaterializationEnv::empty()).unwrap();
  drop(closed);
  interpreter.init();
  interpreter
}

fn signal(interpreter: &mut GraphInterpreter, stage: usize, f: impl FnOnce(&mut StageContext<'_>)) {
  interpreter.with_stage_context(stage, f).expect("stage running");
  interpreter.execute(LIMIT);
}

#[test]
fn partition_releases_the_partitioner_capture_after_completion() {
  let captured = Arc::new(());
  let weak: Weak<()> = Arc::downgrade(&captured);
  let element = Arc::new(());
  let element_weak = Arc::downgrade(&element);
  let mut interpreter = partition_graph(captured);
  signal(&mut interpreter, SINK1, |cx| cx.pull(InletId::new(0)).unwrap());
  signal(&mut interpreter, SOURCE, |cx| cx.push(OutletId::new(0), Tracked { _marker: element }).unwrap());
  signal(&mut interpreter, SOURCE, |cx| cx.complete(OutletId::new(0)));
  assert!(interpreter.stage(1).is_finalized(), "the partition stops after upstream completes");
  assert!(element_weak.upgrade().is_none(), "the routed element is not kept");
  assert!(weak.upgrade().is_none(), "the finalized partition releases its partitioner");
  drop(interpreter);
}

#[test]
fn partition_drops_a_parked_element_when_cancelled() {
  let captured = Arc::new(());
  let weak = Arc::downgrade(&captured);
  let element = Arc::new(());
  let element_weak = Arc::downgrade(&element);
  let mut interpreter = partition_graph(captured);
  signal(&mut interpreter, SINK0, |cx| cx.pull(InletId::new(0)).unwrap());
  signal(&mut interpreter, SOURCE, |cx| cx.push(OutletId::new(0), Tracked { _marker: element }).unwrap());
  assert!(element_weak.upgrade().is_some(), "the element waits for output 1");
  signal(&mut interpreter, SINK1, |cx| cx.cancel(InletId::new(0), None));
  signal(&mut interpreter, SINK0, |cx| cx.cancel(InletId::new(0), None));
  assert!(element_weak.upgrade().is_none(), "cancelling drops the parked element");
  assert!(weak.upgrade().is_none(), "the cancelled partition releases its partitioner");
}

#[test]
fn wire_tap_releases_overwritten_and_cancelled_elements() {
  let mut b = GraphDsl::new();
  let source = b.add(SourceStage);
  let stage = b.add(WireTap::new());
  let main = b.add(SinkStage);
  let tap = b.add(SinkStage);
  b.connect(source, stage.inlet()).unwrap();
  b.connect(stage.out(0), main).unwrap();
  b.connect(stage.out(1), tap).unwrap();
  let (mut graph, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  graph.init();

  let mut push = |element: Arc<()>| {
    signal(&mut graph, main.stage(), |cx| cx.pull(InletId::new(0)).unwrap());
    signal(&mut graph, source.stage(), |cx| cx.push(OutletId::new(0), Tracked { _marker: element }).unwrap());
  };
  let first = Arc::new(());
  let first_weak = Arc::downgrade(&first);
  push(first);
  assert!(first_weak.upgrade().is_some());

  let latest = Arc::new(());
  let latest_weak = Arc::downgrade(&latest);
  push(latest);
  assert!(first_weak.upgrade().is_none());
  assert!(latest_weak.upgrade().is_some());
  signal(&mut graph, tap.stage(), |cx| cx.cancel(InletId::new(0), None));
  assert!(latest_weak.upgrade().is_none());
  assert!(!graph.is_completed());
}
