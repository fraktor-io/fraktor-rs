// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Reusable blueprint, isolation, validation, and Arc-lifetime tests (#107).

extern crate fraktor_actor;

#[allow(dead_code, reason = "shared test system helpers for actor interop tests")]
mod support {
  mod test_system;

  pub(super) use test_system::TestSystem;
}

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, FailureMatcher},
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  flow_control::{KillSwitch, KillSwitches, SharedKillSwitch, UniqueKillSwitch},
  graph_ops::{FlowShape, GraphDsl, GraphStage, Inlet, Outlet, PartialGraph, StageRef, TypedFlow},
  materializer::StreamMaterializer,
  operators::{FlowStage, MapStage, OverflowStrategy, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_kernel_domain::graph_ops::GraphWiringError;
use support::TestSystem;

const LIMIT: usize = 10_000;

#[derive(Clone)]
struct CountingSource {
  items: Vec<i32>,
  mat_counter: Arc<AtomicUsize>,
}

struct VecOut {
  items: Vec<i32>,
  index: usize,
}

impl OutHandler for VecOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(&val) = self.items.get(self.index) {
      self.index += 1;
      cx.push(OutletId::new(0), val).map_err(StreamError::from_protocol)
    } else {
      cx.complete(OutletId::new(0));
      Ok(())
    }
  }
}

impl GraphStage for CountingSource {
  type Mat = usize;
  type Shape = Outlet<i32>;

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
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let id = self.mat_counter.fetch_add(1, Ordering::SeqCst) + 1;
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_out_handler(0, Box::new(VecOut { items: self.items.clone(), index: 0 }));
    Ok((logic, id))
  }
}

struct CollectIn {
  out: Arc<Mutex<Vec<i32>>>,
}

impl InHandler for CollectIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let val = cx.grab::<i32>(InletId::new(0))?;
    self.out.lock().unwrap().push(val);
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}

struct CollectSink;

impl GraphStage for CollectSink {
  type Mat = Arc<Mutex<Vec<i32>>>;
  type Shape = Inlet<i32>;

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
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let out = Arc::new(Mutex::new(Vec::new()));
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    logic.set_in_handler(0, Box::new(CollectIn { out: out.clone() }));
    Ok((logic, out))
  }
}

/// A counter that resets to 0 on `Clone` so disjoint field captures cannot hide copied functions.
struct ResetOnCloneCounter(Arc<AtomicUsize>);

impl ResetOnCloneCounter {
  fn new() -> Self {
    Self(Arc::new(AtomicUsize::new(0)))
  }

  fn next(&self) -> usize {
    self.0.fetch_add(1, Ordering::SeqCst) + 1
  }
}

impl Clone for ResetOnCloneCounter {
  fn clone(&self) -> Self {
    Self::new()
  }
}

#[test]
fn closed_graph_materializes_multiple_times_with_independent_values_and_state() {
  let mat_counter = Arc::new(AtomicUsize::new(0));
  let mut b = GraphDsl::new();
  let (src, src_mat) = b.add_mat(CountingSource { items: vec![10, 20, 30], mat_counter: mat_counter.clone() });
  let (sink, sink_mat) = b.add_mat(CollectSink);
  b.connect(src, sink).unwrap();
  let root = b.combine(src_mat, sink_mat, |id, out| (id, out)).unwrap();
  let graph = b.build(root).unwrap();

  let cloned = graph.clone();
  let (mut interp1, (id1, out1)) = graph.materialize(&MaterializationEnv::empty()).unwrap();
  let (mut interp2, (id2, out2)) = cloned.materialize(&MaterializationEnv::empty()).unwrap();
  interp1.init();
  interp1.execute(LIMIT);
  interp2.init();
  interp2.execute(LIMIT);

  assert_eq!((id1, id2), (1, 2));
  assert_eq!(*out1.lock().unwrap(), vec![10, 20, 30]);
  assert_eq!(*out2.lock().unwrap(), vec![10, 20, 30]);
  assert!(!Arc::ptr_eq(&out1, &out2), "each materialization must produce its own collector");
}

#[test]
fn partial_graph_embedded_twice_renumbers_ports_and_runs_discarded_branches() {
  let discarded_ran = Arc::new(AtomicUsize::new(0));
  let flag = discarded_ran.clone();
  let partial = PartialGraph::create(move |b| {
    let map = b.add(TypedFlow::new(MapStage::new(|x: i32| x + 1)));
    let empty = b.not_used();
    let f = flag.clone();
    let side = b.map(empty, move |NotUsed| {
      f.fetch_add(1, Ordering::SeqCst);
    })?;
    b.discard(side)?;
    let root = b.not_used();
    Ok((FlowShape::new(map.inlet(), map.outlet()), root))
  })
  .unwrap();

  let mut b = GraphDsl::new();
  let (src, _) = b.add_mat(CountingSource { items: vec![1, 2], mat_counter: Arc::new(AtomicUsize::new(0)) });
  let (p1, m1) = b.add_partial(&partial);
  let (p2, m2) = b.add_partial(&partial);
  b.discard(m1).unwrap();
  b.discard(m2).unwrap();
  let (sink, sink_mat) = b.add_mat(CollectSink);
  b.connect(src, p1.inlet()).unwrap();
  b.connect(p1.outlet(), p2.inlet()).unwrap();
  b.connect(p2.outlet(), sink).unwrap();

  let graph = b.build(sink_mat).unwrap();
  assert_eq!(discarded_ran.load(Ordering::SeqCst), 0, "transforms must not run at assembly time");
  let (mut interp, out) = graph.materialize(&MaterializationEnv::empty()).unwrap();
  assert_eq!(discarded_ran.load(Ordering::SeqCst), 2, "discarded branch runs once per embedding");
  interp.init();
  interp.execute(LIMIT);
  assert_eq!(*out.lock().unwrap(), vec![3, 4]);
}

#[test]
fn shared_user_function_is_not_cloned_across_materializations() {
  let counter = ResetOnCloneCounter::new();
  let map = MapStage::new(move |x: i32| x + counter.next() as i32);
  let mut b = GraphDsl::new();
  let (src, src_mat) = b.add_mat(CountingSource { items: vec![0, 0], mat_counter: Arc::new(AtomicUsize::new(0)) });
  b.discard(src_mat).unwrap();
  let stage = b.add(TypedFlow::new(map));
  let (sink, sink_mat) = b.add_mat(CollectSink);
  b.connect(src, stage.inlet()).unwrap();
  b.connect(stage.outlet(), sink).unwrap();
  let graph = b.build(sink_mat).unwrap();

  let (mut i1, out1) = graph.materialize(&MaterializationEnv::empty()).unwrap();
  i1.init();
  i1.execute(LIMIT);
  let (mut i2, out2) = graph.materialize(&MaterializationEnv::empty()).unwrap();
  i2.init();
  i2.execute(LIMIT);

  assert_eq!(*out1.lock().unwrap(), vec![1, 2]);
  assert_eq!(*out2.lock().unwrap(), vec![3, 4]);
}

#[test]
fn unique_and_shared_kill_switch_materialized_values_and_unstarted_listener_count() {
  let single = StageRef::from(TypedFlow::new(KillSwitches::single::<i32>()));
  let mut b = GraphDsl::new();
  let (src, src_mat) = b.add_mat(CountingSource { items: vec![1], mat_counter: Arc::new(AtomicUsize::new(0)) });
  b.discard(src_mat).unwrap();
  let (ks1, sw1) = b.add_mat::<TypedFlow<_>>(single.clone());
  let (ks2, sw2) = b.add_mat::<TypedFlow<_>>(single);
  let (sink, sink_mat) = b.add_mat(CollectSink);
  b.discard(sink_mat).unwrap();
  b.connect(src, ks1.inlet()).unwrap();
  b.connect(ks1.outlet(), ks2.inlet()).unwrap();
  b.connect(ks2.outlet(), sink).unwrap();
  let both = b.combine(sw1, sw2, |a: UniqueKillSwitch, b: UniqueKillSwitch| (a, b)).unwrap();
  let closed = b.build(both).unwrap();

  let (_, (a1, b1)) = closed.materialize(&MaterializationEnv::empty()).unwrap();
  let (_, (a2, b2)) = closed.materialize(&MaterializationEnv::empty()).unwrap();
  a1.shutdown();
  // Shutting down a1 must not affect b1, a2, or b2.
  b1.shutdown();
  a2.shutdown();
  b2.shutdown();

  // SharedKillSwitch: unstarted interpreter leaves listener_count == 0 while alive and after drop.
  let shared = KillSwitches::shared("shared");
  let shared_stage = shared.flow::<i32>();
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let cx = CreateContext::new(&attrs, &env);
  let (unstarted_logic, returned_sw): (StageLogic, SharedKillSwitch) =
    shared_stage.create_logic_and_materialized_value(0, 1, &cx).unwrap();
  assert_eq!(returned_sw, shared);
  assert_eq!(shared.termination_signal().listener_count(), 0, "unstarted logic must not register");
  drop(unstarted_logic);
  assert_eq!(shared.termination_signal().listener_count(), 0);
}

#[test]
fn actor_ref_source_registers_in_each_materialization_env_supervisor() {
  let (_sys1, sup1) = TestSystem::start("blueprint-reuse-env-1");
  let (_sys2, sup2) = TestSystem::start("blueprint-reuse-env-2");
  let source =
    ActorRefSource::<i32>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 4, OverflowStrategy::Fail);

  let env1 = MaterializationEnv::empty().with_supervisor(sup1.clone());
  let env2 = MaterializationEnv::empty().with_supervisor(sup2.clone());
  let attrs = Attributes::none();

  let (_, ref1) = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env1)).unwrap();
  let (_, ref2) = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env2)).unwrap();
  assert_ne!(ref1.path(), ref2.path());
  assert_eq!(ref1.path().parent(), sup1.actor_ref().path());
  assert_eq!(ref2.path().parent(), sup2.actor_ref().path());

  let empty_env = MaterializationEnv::empty();
  let err = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &empty_env)).err().unwrap();
  assert!(err.to_string().contains("StreamSupervisor"), "unexpected error: {err}");
}

#[test]
fn graph_dsl_rejects_open_port_mismatch_unknown_port_and_foreign_mat() {
  // Open-port mismatch in build_partial
  let mut b = GraphDsl::new();
  let map = b.add(TypedFlow::new(MapStage::new(|x: i32| x)));
  let root = b.not_used();
  assert_eq!(b.build_partial(map.inlet(), root).err(), Some(GraphWiringError::UnwiredPort));

  // Unknown port in connect
  let mut b = GraphDsl::new();
  let map = b.add(TypedFlow::new(MapStage::new(|x: i32| x)));
  let bogus_inlet = Inlet::<i32>::new(99, 0);
  assert_eq!(b.connect(map.outlet(), bogus_inlet).err(), Some(GraphWiringError::UnknownPort));

  // Foreign Mat value rejected by map, combine, discard, build
  let mut b1 = GraphDsl::new();
  let mut b2 = GraphDsl::new();
  let foreign1 = b2.not_used();
  assert_eq!(b1.map(foreign1, |NotUsed| 1_i32).err(), Some(GraphWiringError::ForeignMatValue));
  let foreign2 = b2.not_used();
  let local = b1.not_used();
  assert_eq!(b1.combine(local, foreign2, |_, _| ()).err(), Some(GraphWiringError::ForeignMatValue));
  let foreign3 = b2.not_used();
  assert_eq!(b1.discard(foreign3).err(), Some(GraphWiringError::ForeignMatValue));
  let foreign4 = b2.not_used();
  assert_eq!(b1.build(foreign4).err(), Some(GraphWiringError::ForeignMatValue));
}

#[test]
fn blueprints_release_captured_arcs_and_survive_reentrant_drop() {
  let token = Arc::new(());
  let weak = Arc::downgrade(&token);

  {
    let captured = token.clone();
    let map = MapStage::new(move |x: i32| {
      let _keep = &captured;
      x + 1
    });
    let mut b = GraphDsl::new();
    let src = b.add(CountingSource { items: vec![1], mat_counter: Arc::new(AtomicUsize::new(0)) });
    let stage = b.add(TypedFlow::new(map));
    let sink = b.add(CollectSink);
    b.connect(src, stage.inlet()).unwrap();
    b.connect(stage.outlet(), sink).unwrap();
    let closed = b.build_closed().unwrap();
    let (mut interp, _) = closed.materialize(&MaterializationEnv::empty()).unwrap();
    interp.init();
    interp.execute(LIMIT);
  }
  drop(token);
  assert!(weak.upgrade().is_none(), "blueprint and interpreter must release all captured Arcs");

  // DSL Source / Flow / Sink / RunnableGraph reuse + Arc release
  let dsl_token = Arc::new(());
  let dsl_weak = Arc::downgrade(&dsl_token);
  {
    let mat = StreamMaterializer::defaults();
    let t = dsl_token.clone();
    let flow = Flow::from_function(
      move |x: i32| {
        let _keep = &t;
        x * 2
      },
      "mat",
    );
    let source = Source::single(21);
    let sink = Sink::from_materializer(|_pub, _m| 7_i32);
    let runnable = source.to_mat(sink);
    let r2 = runnable.clone();
    assert_eq!(runnable.run(&mat), 7);
    assert_eq!(r2.run(&mat), 7);
    let (mut f1, m1) = flow.materialize_with_attrs(&mat, &Attributes::none()).unwrap();
    let (mut f2, m2) = flow.clone().materialize_with_attrs(&mat, &Attributes::none()).unwrap();
    assert_eq!((f1(21), m1), (42, "mat"));
    assert_eq!((f2(10), m2), (20, "mat"));
  }
  drop(dsl_token);
  assert!(dsl_weak.upgrade().is_none(), "DSL blueprints must release all captured Arcs");
}
