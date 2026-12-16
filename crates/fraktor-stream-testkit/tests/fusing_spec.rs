// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../FusingSpec.scala` (#1888, #114).

extern crate fraktor_actor;

use core::cell::Cell;
use std::{
  collections::VecDeque,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::SendBox,
  error::StreamError,
  fusing::{ActorGraphInterpreter, GraphInterpreterShell},
  graph_ops::{Broadcast, GraphDsl, GraphFlow, GraphFragment, GraphStage, Inlet, IslandGraph, Merge, Outlet},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::{IslandTracking, NotUsed},
};
use fraktor_stream_testkit::testkit::{GraphSeqResult, GraphSeqSink, GraphVecSource};

#[test]
fn same_island_stages_fuse_while_async_boundaries_create_cross_island_wires() {
  let mut tracking = IslandTracking::new();
  let s0 = tracking.wire_in().unwrap();
  assert_eq!(s0, 0);
  assert!(tracking.wire_out_is_fused(0).unwrap());

  tracking.enter_island(1);
  let child_slot = tracking.wire_in().unwrap();
  assert_eq!(child_slot, 0);
  assert!(!tracking.wire_out_is_fused(0).unwrap());
  assert!(tracking.wire_out_is_fused(1).unwrap());
  let _ = tracking.exit_island().unwrap();

  let s1 = tracking.wire_in().unwrap();
  assert_eq!(s1, 1);
}

#[test]
fn boundary_batch_delivery_respects_demand_and_stops_on_failure() {
  let mut actor = ActorGraphInterpreter::new("disp-a", 4, GraphInterpreterShell::new(1, "island-a"));
  actor.receive_batch(vec![10, 20, 30], 2);
  assert_eq!(actor.deliver_from_batch(), Some(10));
  assert_eq!(actor.deliver_from_batch(), Some(20));
  assert_eq!(actor.deliver_from_batch(), None);
  assert_eq!(actor.batch_buffered_len(), 1);
  actor.fail_batch_boundary();
  assert!(actor.is_batch_failed());
  assert_eq!(actor.deliver_from_batch(), None);
  assert_eq!(actor.delivered_from_batch(), &[10, 20]);
}

#[test]
fn sync_processing_limit_one_yields_with_resume_and_continues() {
  let mut actor = ActorGraphInterpreter::new("disp-b", 1, GraphInterpreterShell::new(1, "island-b"));
  actor.enqueue_short_circuit(1);
  assert_eq!(actor.current_limit(), 0);
  actor.enqueue_short_circuit(2);
  assert!(actor.is_resume_pending());
  actor.handle_resume();
  assert!(!actor.is_resume_pending());
  assert_eq!(actor.short_circuit_len(), 0);
  assert_eq!(actor.current_limit(), 0);
}

#[test]
fn non_sync_element_crosses_async_boundary_via_send_box() {
  fn require_send_sync<T: Send + Sync>(_: &T) {}
  let payload = SendBox::new(Cell::new(123u32));
  require_send_sync(&payload);
  assert!(payload.is_present());
  let taken = payload.take().unwrap();
  assert_eq!(taken.get(), 123);
  assert!(!payload.is_present());
}

#[derive(Clone)]
struct TestSource {
  items: VecDeque<i32>,
  fail: Option<&'static str>,
  cancel: Option<Arc<Mutex<Option<Option<String>>>>>,
}

impl OutHandler for TestSource {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(e) = self.items.pop_front() {
      let _ = cx.push(OutletId::new(0), e);
    } else if let Some(m) = self.fail.take() {
      cx.fail(OutletId::new(0), StreamError::from_message(m));
      cx.complete_stage();
    } else {
      cx.complete_stage();
    }
    Ok(())
  }
  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    if let Some(slot) = &self.cancel {
      *slot.lock().unwrap() = Some(cause.map(|e| e.to_string()));
    }
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for TestSource {
  type Shape = Outlet<i32>;
  type Mat = NotUsed;
  fn inlet_count(&self) -> usize {
    0
  }
  fn outlet_count(&self) -> usize {
    1
  }
  fn shape(&self, s: usize) -> Self::Shape {
    Outlet::new(s, 0)
  }
  fn create_logic_and_materialized_value(
    &self,
    _: Vec<usize>,
    outs: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut l = StageLogic::new(Vec::new(), outs);
    l.set_out_handler(0, Box::new(self.clone()));
    Ok((l, NotUsed))
  }
}

#[derive(Clone)]
struct ControlledSink {
  fail: Option<&'static str>,
  got: Arc<Mutex<Vec<i32>>>,
  on_fail: Option<Arc<Mutex<Option<String>>>>,
}

impl InHandler for ControlledSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.got.lock().unwrap().push(cx.grab(InletId::new(0))?);
    if self.on_fail.is_none() {
      cx.cancel(InletId::new(0), None);
      cx.complete_stage();
    }
    Ok(())
  }
  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    if let Some(slot) = &self.on_fail {
      *slot.lock().unwrap() = Some(err.to_string());
    }
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for ControlledSink {
  type Shape = Inlet<i32>;
  type Mat = NotUsed;
  fn inlet_count(&self) -> usize {
    1
  }
  fn outlet_count(&self) -> usize {
    0
  }
  fn shape(&self, s: usize) -> Self::Shape {
    Inlet::new(s, 0)
  }
  fn create_logic_and_materialized_value(
    &self,
    ins: Vec<usize>,
    _: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut l = StageLogic::new(ins, Vec::new());
    let fail = self.fail;
    l.set_pre_start(move |cx| {
      if let Some(msg) = fail {
        cx.fail_stage(StreamError::from_message(msg));
      } else {
        let _ = cx.pull(InletId::new(0));
      }
      Ok(())
    });
    l.set_in_handler(0, Box::new(self.clone()));
    Ok((l, NotUsed))
  }
}

fn run_async_seq(src: GraphFragment<Outlet<i32>, NotUsed>, rounds: usize) -> GraphSeqResult<i32> {
  let mut b = GraphDsl::new();
  let (s, m) = src.async_boundary().add_to(&mut b).unwrap();
  b.discard(m).unwrap();
  let (sink, mat) = b.add_mat_with_attributes(GraphSeqSink::new(), Attributes::input_buffer(16, 16).unwrap());
  b.connect(s, sink).unwrap();
  let closed = b.build(mat).unwrap();
  assert_eq!((closed.island_count(), closed.cross_island_edge_count()), (2, 1));
  assert!(closed.materialize(&MaterializationEnv::empty()).is_err());
  let (mut g, res) = closed.materialize_islands(&MaterializationEnv::empty()).unwrap();
  g.init();
  g.execute(rounds, 1_024);
  assert!(g.is_completed());
  res
}

#[test]
fn preserve_elements_across_repeated_and_chained_asynchronous_boundary_batches() {
  let elems: Vec<i32> = (1..=5000).collect();
  let res = run_async_seq(GraphFragment::from_stage(GraphVecSource::new(elems.clone())), 10_000);
  assert_eq!((res.terminal(), res.elements()), (Some(Ok(())), elems.clone()));

  let buf = Attributes::input_buffer(16, 16).unwrap();
  let mut b = GraphDsl::new();
  let (s, m1) = GraphFragment::from_stage(GraphVecSource::new(elems.clone())).async_boundary().add_to(&mut b).unwrap();
  let (mid, m2) =
    GraphFlow::<i32, i32, NotUsed>::identity().add_attributes(buf.clone()).async_boundary().add_to(&mut b).unwrap();
  let (sink, mat) = b.add_mat_with_attributes(GraphSeqSink::new(), buf);
  b.discard(m1).unwrap();
  b.discard(m2).unwrap();
  b.connect(s, mid.inlet()).unwrap();
  b.connect(mid.outlet(), sink).unwrap();
  let closed = b.build(mat).unwrap();
  assert_eq!((closed.island_count(), closed.cross_island_edge_count()), (3, 2));
  let (mut g, res) = closed.materialize_islands(&MaterializationEnv::empty()).unwrap();
  g.init();
  g.execute(20_000, 1_024);
  assert!(g.is_completed() && res.terminal() == Some(Ok(())) && res.elements() == elems);
}

#[test]
fn drain_asynchronous_boundary_batches_before_failing() {
  let elems: Vec<i32> = (1..=64).collect();
  let res = run_async_seq(
    GraphFragment::from_stage(TestSource { items: elems.iter().copied().collect(), fail: Some("boom"), cancel: None }),
    1_000,
  );
  assert_eq!(res.elements(), elems);
  assert!(matches!(res.terminal(), Some(Err(msg)) if msg.contains("boom")));
  let (got, seen_err) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(None)));
  let (mut g, _, _) = make_controlled_graph(
    TestSource { items: [1].into(), fail: Some("boom"), cancel: None },
    ControlledSink { fail: None, got: got.clone(), on_fail: Some(seen_err.clone()) },
  );
  g.init();
  g.execute(1_000, 256);
  assert!(g.is_completed() && *got.lock().unwrap() == [1]);
  assert!(matches!(seen_err.lock().unwrap().as_deref(), Some(m) if m.contains("boom")));
}

fn make_controlled_graph(src: TestSource, sink: ControlledSink) -> (IslandGraph, usize, usize) {
  let mut b = GraphDsl::new();
  let (s, m) = GraphFragment::from_stage(src).async_boundary().add_to(&mut b).unwrap();
  b.discard(m).unwrap();
  let k = b.add_with_attributes(sink, Attributes::input_buffer(16, 16).unwrap());
  b.connect(s, k).unwrap();
  let closed = b.build_closed().unwrap();
  let (src_i, sink_i) = (closed.stage_island(0).unwrap(), closed.stage_island(1).unwrap());
  (closed.materialize_islands(&MaterializationEnv::empty()).unwrap().0, src_i, sink_i)
}

#[test]
fn propagate_cancellation_with_asynchronous_boundary_elements_in_flight() {
  let (cancel, got) = (Arc::new(Mutex::new(None)), Arc::new(Mutex::new(Vec::new())));
  let (mut g, _, _) = make_controlled_graph(
    TestSource { items: (1..=64).collect(), fail: None, cancel: Some(cancel.clone()) },
    ControlledSink { fail: None, got: got.clone(), on_fail: None },
  );
  g.init();
  g.execute(1_000, 256);
  assert!(g.is_completed() && *got.lock().unwrap() == vec![1] && cancel.lock().unwrap().is_some());
}

#[test]
fn propagate_downstream_errors_through_async_boundary() {
  let cancel = Arc::new(Mutex::new(None));
  let (mut g, src_i, sink_i) = make_controlled_graph(
    TestSource { items: (1..=100).collect(), fail: None, cancel: Some(cancel.clone()) },
    ControlledSink { fail: Some("I hate mondays"), got: Arc::new(Mutex::new(Vec::new())), on_fail: None },
  );
  assert!(g.init_island(sink_i));
  g.step_island(sink_i, 64, 64);
  assert!(cancel.lock().unwrap().is_none() && g.init_island(src_i));
  g.execute(100, 64);
  assert!(
    g.is_completed() && matches!(cancel.lock().unwrap().clone(), Some(Some(msg)) if msg.contains("I hate mondays"))
  );
}

#[test]
fn graph_dsl_diamond_splits_async_branch_and_nested_fragments_keep_distinct_islands() {
  let inner = GraphFlow::from_fn(|x: i32| x * 10).async_boundary();
  let mut b = GraphDsl::new();
  let (src, bcast, merge) = (
    b.add(GraphVecSource::new(vec![1, 2, 3])),
    b.add(Broadcast::new(2, false).unwrap()),
    b.add(Merge::new(2, false).unwrap()),
  );
  let (branch, m) = GraphFlow::from_fn(|x: i32| x * 2).via(inner).async_boundary().add_to(&mut b).unwrap();
  b.discard(m).unwrap();
  let (sink, mat) = b.add_mat(GraphSeqSink::new());
  b.connect(src, bcast.inlet()).unwrap();
  b.connect(bcast.out(0), branch.inlet()).unwrap();
  b.connect(branch.outlet(), merge.in_port(0)).unwrap();
  b.connect(bcast.out(1), merge.in_port(1)).unwrap();
  b.connect(merge.outlet(), sink).unwrap();
  let closed = b.build(mat).unwrap();
  assert_eq!((closed.island_count(), closed.cross_island_edge_count()), (3, 3));
  let (mut g, res) = closed.materialize_islands(&MaterializationEnv::empty()).unwrap();
  g.init();
  g.execute(1_000, 256);
  let mut got = res.elements();
  got.sort_unstable();
  assert!(g.is_completed() && got == vec![1, 2, 3, 20, 40, 60]);
}
