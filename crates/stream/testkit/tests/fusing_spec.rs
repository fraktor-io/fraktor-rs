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

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, SyncProcessingLimitAttribute},
  boundary::SendBox,
  error::StreamError,
  fusing::{ActorGraphInterpreter, GraphInterpreterShell},
  graph_ops::{
    junction::{Broadcast, Merge},
    GraphDsl, GraphFlow, GraphFragment, GraphStage, IslandGraph,
  },
  materializer::StreamMaterializer,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::{IslandTracking, NotUsed},
};
use fraktor_stream_testkit::testkit::graph::{GraphSeqSink, GraphVecSource};

// FusingSpec: work with async boundaries (IslandTracking slot/wire locality)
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

// FusingSpec: two-tier shellEventLimit (InputBuffer.max * 16)
#[test]
fn two_tier_shell_event_limit_scales_with_input_buffer_max() {
  let default_shell = GraphInterpreterShell::new(1, "island-default");
  assert_eq!(default_shell.shell_event_limit(), 256);

  let small_shell = GraphInterpreterShell::new(2, "island-small").with_input_buffer_max(4);
  assert_eq!(small_shell.shell_event_limit(), 64);

  let clamped_shell = GraphInterpreterShell::new(3, "island-zero").with_input_buffer_max(0);
  assert_eq!(clamped_shell.shell_event_limit(), 16);
}

// FusingSpec: subfused shell registration queues short-circuit Resume
#[test]
fn register_shell_enqueues_short_circuit_resume_and_completes_cleanly() {
  let mut actor = ActorGraphInterpreter::new("disp-b", 1, GraphInterpreterShell::new(1, "island-b"));
  actor.register_shell(GraphInterpreterShell::new(2, "subfused"));
  assert_eq!(actor.new_shell_count(), 1);
  assert_eq!(actor.short_circuit_len(), 1);
  assert!(actor.finish_shell_registration());
  assert_eq!(actor.active_shell_count(), 2);
  assert!(actor.complete_shell(1));
  assert!(!actor.is_stopped());
  assert!(actor.complete_shell(2));
  assert!(actor.is_stopped());
}

// FusingSpec: non-Sync element across async boundary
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

#[derive(Default)]
struct Obs {
  got: Vec<i32>,
  cancel: Option<Option<String>>,
  err: Option<String>,
}

#[derive(Clone)]
struct TestSource {
  items: VecDeque<i32>,
  fail: Option<&'static str>,
  obs: Arc<Mutex<Obs>>,
}

impl OutHandler for TestSource {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(e) = self.items.pop_front() {
      let _ = cx.push(OutletId::new(0), e);
    } else {
      if let Some(m) = self.fail.take() {
        cx.fail(OutletId::new(0), StreamError::from_message(m));
      }
      cx.complete_stage();
    }
    Ok(())
  }
  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.obs.lock().unwrap().cancel = Some(cause.map(|e| e.to_string()));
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
  obs: Arc<Mutex<Obs>>,
  cancel_on_push: bool,
}

impl InHandler for ControlledSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.obs.lock().unwrap().got.push(cx.grab(InletId::new(0))?);
    if self.cancel_on_push {
      cx.cancel(InletId::new(0), None);
      cx.complete_stage();
    }
    Ok(())
  }
  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    self.obs.lock().unwrap().err = Some(err.to_string());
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

// FusingSpec: preserve elements across repeated and chained async boundary batches
#[test]
fn preserve_elements_across_repeated_and_chained_asynchronous_boundary_batches() {
  let (elems, buf) = ((1..=5000).collect::<Vec<i32>>(), Attributes::input_buffer(16, 16).unwrap());
  for chained in [false, true] {
    let mut b = GraphDsl::new();
    let (s, m1) =
      GraphFragment::from_stage(GraphVecSource::new(elems.clone())).async_boundary().add_to(&mut b).unwrap();
    let (sink, mat) = b.add_mat_with_attributes(GraphSeqSink::new(), buf.clone());
    b.discard(m1).unwrap();
    if chained {
      let (mid, m2) =
        GraphFlow::<i32, i32, NotUsed>::identity().add_attributes(buf.clone()).async_boundary().add_to(&mut b).unwrap();
      b.discard(m2).unwrap();
      b.connect(s, mid.inlet()).unwrap();
      b.connect(mid.outlet(), sink).unwrap();
    } else {
      b.connect(s, sink).unwrap();
    }
    let closed = b.build(mat).unwrap();
    assert_eq!((closed.island_count(), closed.cross_island_edge_count()), if chained { (3, 2) } else { (2, 1) });
    assert!(closed.materialize(&MaterializationEnv::empty()).is_err());
    let (mut g, res) = closed.materialize_islands(&MaterializationEnv::empty()).unwrap();
    g.init();
    g.execute(if chained { 20_000 } else { 10_000 }, 1_024);
    assert!(g.is_completed() && res.terminal() == Some(Ok(())) && res.elements() == elems);
  }
}

fn make_controlled(
  count: i32,
  src_fail: Option<&'static str>,
  sink_fail: Option<&'static str>,
  cancel_on_push: bool,
) -> (IslandGraph, usize, usize, Arc<Mutex<Obs>>) {
  let (obs, mut b) = (Arc::new(Mutex::new(Obs::default())), GraphDsl::new());
  let src = TestSource { items: (1..=count).collect(), fail: src_fail, obs: obs.clone() };
  let (s, m) = GraphFragment::from_stage(src).async_boundary().add_to(&mut b).unwrap();
  b.discard(m).unwrap();
  let sink = ControlledSink { fail: sink_fail, obs: obs.clone(), cancel_on_push };
  let k = b.add_with_attributes(sink, Attributes::input_buffer(16, 16).unwrap());
  b.connect(s, k).unwrap();
  let closed = b.build_closed().unwrap();
  let (src_i, sink_i) = (closed.stage_island(0).unwrap(), closed.stage_island(1).unwrap());
  (closed.materialize_islands(&MaterializationEnv::empty()).unwrap().0, src_i, sink_i, obs)
}

// FusingSpec: propagate upstream failure immediately across async boundary
#[test]
fn propagate_upstream_failure_across_asynchronous_boundary_immediately() {
  let (mut g, _, _, obs) = make_controlled(8, Some("boom"), None, false);
  g.init();
  g.execute(1_000, 256);
  let o = obs.lock().unwrap();
  assert!(g.is_completed() && o.got == [1] && matches!(o.err.as_deref(), Some(m) if m.contains("boom")));
  let (mut idle, _, _, _) = make_controlled(4, None, None, false);
  idle.init();
  idle.try_abort(StreamError::from_message("abort"));
  idle.finish();
  assert!(idle.is_completed());
}

// FusingSpec: propagate cancellation with async boundary elements in flight
#[test]
fn propagate_cancellation_with_asynchronous_boundary_elements_in_flight() {
  let (mut g, _, _, obs) = make_controlled(64, None, None, true);
  g.init();
  g.execute(1_000, 256);
  assert!(g.is_completed() && obs.lock().unwrap().got == [1] && obs.lock().unwrap().cancel.is_some());
}

// FusingSpec: propagate downstream errors through async boundary (akka#29194)
#[test]
fn propagate_downstream_errors_through_async_boundary() {
  let (mut g, src_i, sink_i, obs) = make_controlled(100, None, Some("I hate mondays"), true);
  assert!(g.init_island(sink_i));
  g.step_island(sink_i, 64, 64);
  assert!(obs.lock().unwrap().cancel.is_none() && g.init_island(src_i));
  g.execute(100, 64);
  assert!(
    g.is_completed() && matches!(obs.lock().unwrap().cancel.clone(), Some(Some(m)) if m.contains("I hate mondays"))
  );
}

#[test]
fn graph_dsl_diamond_splits_async_branch_and_nested_fragments_keep_distinct_islands() {
  let inner = GraphFlow::from_fn(|x: i32| x * 10).async_boundary();
  let mut b = GraphDsl::new();
  let src = b.add(GraphVecSource::new(vec![1, 2, 3]));
  let (bcast, merge) = (b.add(Broadcast::new(2, false).unwrap()), b.add(Merge::new(2, false).unwrap()));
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

// A hosted boundary loses nothing at any SyncProcessingLimit
#[test]
fn hosted_asynchronous_boundary_preserves_elements_at_low_sync_processing_limits() {
  let elems = (1..=5000).collect::<Vec<i32>>();
  for limit in [1, 2, 3, 5, 10, 1000] {
    let mut system = ActorSystem::new("FusingLowLimit", Arc::new(ChannelBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let materializer =
      StreamMaterializer::from_attributes(Attributes::from_attribute(SyncProcessingLimitAttribute::new(limit)))
        .with_supervisor(&supervisor);
    let mut builder = GraphDsl::new();
    let (source, value) =
      GraphFragment::from_stage(GraphVecSource::new(elems.clone())).async_boundary().add_to(&mut builder).unwrap();
    let (sink, mat) = builder.add_mat(GraphSeqSink::new());
    builder.discard(value).unwrap();
    builder.connect(source, sink).unwrap();
    let result = materializer.materialize_graph(&builder.build(mat).unwrap()).unwrap();
    system.run_until_idle();
    assert_eq!(result.terminal(), Some(Ok(())), "limit {limit}");
    assert_eq!(result.elements(), elems, "limit {limit}");
  }
}
