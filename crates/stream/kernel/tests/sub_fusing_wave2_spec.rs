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

//! Integration specs for Stream Wave 2 (#2788):
//! `SubFusingActorMaterializer`, `RegisterShell`, `shortCircuitBuffer`, sender-side
//! `OnNextBatch` / `BoundaryEvent` mailbox protocol, and two-tier `shellEventLimit`.

extern crate fraktor_actor;

mod quint_replays {
  mod drive;
  mod started_supervisor;

  pub(super) use started_supervisor::await_supervisor;
}

use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  mpsc, Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute, SyncProcessingLimitAttribute},
  error::StreamError,
  fusing::GraphInterpreterShell,
  graph_ops::{GraphDsl, GraphFragment, GraphStage},
  interpreter::GraphInterpreter,
  materializer::StreamMaterializer,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_stream_kernel_domain::{
  boundary::{OutputBatchFlushKind, OutputBatchPolicy},
  interpreter::ShellEventBudget,
};
use quint_replays::await_supervisor;

#[test]
fn sub_fusing_materializer_fuses_child_shell_into_hosting_actor() {
  let mut system = ActorSystem::new("SubFusingWave2Spec", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  await_supervisor(&mut system, &materializer);

  let sub_mat_seen = Arc::new(AtomicBool::new(false));
  let sub_shell_ran = Arc::new(AtomicBool::new(false));
  let sub_mat_flag = sub_mat_seen.clone();
  let sub_shell_flag = sub_shell_ran.clone();

  let mut parent = StageLogic::new(vec![], vec![]);
  parent.set_pre_start(move |cx| {
    if let Some(sub_mat) = cx.sub_fusing_materializer() {
      sub_mat_flag.store(true, Ordering::SeqCst);
      let mut child = StageLogic::new(vec![], vec![]);
      let ran = sub_shell_flag;
      child.set_pre_start(move |child_cx| {
        ran.store(true, Ordering::SeqCst);
        child_cx.complete_stage();
        Ok(())
      });
      let child_interp = GraphInterpreter::new(vec![child], vec![]);
      let _host = sub_mat.materialize_interpreter(child_interp, None)?;
    }
    cx.complete_stage();
    Ok(())
  });

  let interpreter = GraphInterpreter::new(vec![parent], vec![]);
  let _actor_ref = materializer.materialize_interpreter(interpreter, None).expect("materialize parent");
  system.run_until_idle();
  assert!(sub_mat_seen.load(Ordering::SeqCst), "stage must receive SubFusingActorMaterializer");
  assert!(sub_shell_ran.load(Ordering::SeqCst), "subfused child shell must run inside hosting actor");
}

#[test]
fn two_tier_shell_event_limit_and_output_batch_policy_invariants() {
  let shell = GraphInterpreterShell::new(1, "tier-shell").with_input_buffer_max(4);
  assert_eq!(shell.shell_event_limit(), 64);
  assert_eq!(ShellEventBudget::interpreter_limit(1000, shell.shell_event_limit()), 64);
  assert_eq!(ShellEventBudget::remaining_actor_quota(1000, 64, 0), 936);
  assert!(!ShellEventBudget::should_yield_turn(936));
  assert!(ShellEventBudget::should_yield_turn(0));

  assert!(OutputBatchPolicy::flush_kind(0) == OutputBatchFlushKind::None);
  assert!(OutputBatchPolicy::flush_kind(1) == OutputBatchFlushKind::Single);
  assert!(OutputBatchPolicy::flush_kind(2) == OutputBatchFlushKind::Batch);
  assert!(!OutputBatchPolicy::needs_flush_before_enqueue(1023));
  assert!(OutputBatchPolicy::needs_flush_before_enqueue(1024));
  assert_eq!(OutputBatchPolicy::next_len_after_enqueue(1024), 1);
}

#[test]
fn nested_sub_fused_shell_runs_when_its_registering_shell_ends_first() {
  let mut system = ActorSystem::new("NestedSubFusing", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  await_supervisor(&mut system, &materializer);
  let ran = Arc::new(AtomicBool::new(false));
  let grandchild_ran = ran.clone();

  let mut parent = StageLogic::new(vec![], vec![]);
  parent.set_pre_start(move |cx| {
    let mut child = StageLogic::new(vec![], vec![]);
    child.set_pre_start(move |child_cx| {
      let mut grandchild = StageLogic::new(vec![], vec![]);
      grandchild.set_pre_start(move |grandchild_cx| {
        grandchild_ran.store(true, Ordering::SeqCst);
        grandchild_cx.complete_stage();
        Ok(())
      });
      let nested = GraphInterpreter::new(vec![grandchild], vec![]);
      child_cx.sub_fusing_materializer().expect("host").materialize_interpreter(nested, None)?;
      child_cx.complete_stage();
      Ok(())
    });
    let fused = GraphInterpreter::new(vec![child], vec![]);
    cx.sub_fusing_materializer().expect("host").materialize_interpreter(fused, None)?;
    cx.set_keep_going(true);
    Ok(())
  });

  let actor = materializer
    .materialize_interpreter(GraphInterpreter::new(vec![parent], vec![]), None)
    .expect("materialize parent");
  system.run_until_idle();
  assert!(ran.load(Ordering::SeqCst), "the grandchild shell must run");
  assert!(!actor.is_terminated(), "the root keeps the host alive");
}

#[test]
fn shell_registered_while_the_root_stops_starts_in_post_stop() {
  let mut system = ActorSystem::new("FusedInPostStop", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  await_supervisor(&mut system, &materializer);
  let started = Arc::new(AtomicBool::new(false));
  let child_started = started.clone();

  let mut root = StageLogic::new(vec![], vec![]);
  let host = Arc::new(Mutex::new(None));
  let seen = host.clone();
  root.set_pre_start(move |cx| {
    cx.set_keep_going(true);
    *seen.lock().unwrap() = cx.sub_fusing_materializer().cloned();
    Ok(())
  });
  root.set_post_stop_fallible(move || {
    let mut child = StageLogic::new(vec![], vec![]);
    child.set_pre_start(move |cx| {
      child_started.store(true, Ordering::SeqCst);
      cx.complete_stage();
      Ok(())
    });
    let host = host.lock().unwrap().take().expect("host");
    host.materialize_interpreter(GraphInterpreter::new(vec![child], vec![]), None).map(drop)
  });
  let island =
    materializer.materialize_interpreter(GraphInterpreter::new(vec![root], vec![]), None).expect("materialize root");
  system.run_until_idle();
  assert!(!started.load(Ordering::SeqCst));
  system.stop(&island);
  system.run_until_idle();
  assert!(started.load(Ordering::SeqCst), "the shell starts while the island stops");
}

#[test]
fn running_shell_of_a_root_that_ended_at_the_start_is_aborted() {
  let mut system = ActorSystem::new("AbortedInPostStop", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  await_supervisor(&mut system, &materializer);
  let calls = Arc::new(Mutex::new(Vec::new()));
  let (started, stopped) = (calls.clone(), calls.clone());

  let mut root = StageLogic::new(vec![], vec![]);
  root.set_pre_start(move |cx| {
    let mut child = StageLogic::new(vec![], vec![]);
    child.set_pre_start(move |child_cx| {
      started.lock().unwrap().push("started");
      child_cx.set_keep_going(true);
      Ok(())
    });
    child.set_post_stop(move || stopped.lock().unwrap().push("stopped"));
    let fused = GraphInterpreter::new(vec![child], vec![]);
    cx.sub_fusing_materializer().expect("host").materialize_interpreter(fused, None)?;
    cx.complete_stage();
    Ok(())
  });
  let island =
    materializer.materialize_interpreter(GraphInterpreter::new(vec![root], vec![]), None).expect("materialize root");
  system.run_until_idle();
  assert!(island.is_terminated(), "a root that ends as the actor starts stops the actor");
  assert_eq!(*calls.lock().unwrap(), ["started", "stopped"]);
}

#[test]
fn root_pre_start_gets_the_island_actor_as_the_host() {
  let mut system = ActorSystem::new("SubFusingHost", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  await_supervisor(&mut system, &materializer);
  let (tx, rx) = mpsc::channel();

  let mut root = StageLogic::new(vec![], vec![]);
  root.set_pre_start(move |cx| {
    cx.set_keep_going(true);
    let mut child = StageLogic::new(vec![], vec![]);
    child.set_pre_start(|child_cx| {
      child_cx.complete_stage();
      Ok(())
    });
    let sub_mat = cx.sub_fusing_materializer().expect("host");
    let host = sub_mat.materialize_interpreter(GraphInterpreter::new(vec![child], vec![]), None)?;
    tx.send(host).expect("report the host");
    Ok(())
  });

  let island =
    materializer.materialize_interpreter(GraphInterpreter::new(vec![root], vec![]), None).expect("materialize root");
  system.run_until_idle();
  let host = rx.recv().expect("root started");
  assert_eq!(host.path().to_string(), island.path().to_string());
}

struct Probe(Arc<AtomicUsize>);

impl GraphStage for Probe {
  type Mat = NotUsed;
  type Shape = ();

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, _: usize) {}

  fn create_logic_and_materialized_value(
    &self,
    _: Vec<usize>,
    _: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![], vec![]);
    let starts = self.0.clone();
    logic.set_pre_start(move |cx| {
      starts.fetch_add(1, Ordering::SeqCst);
      cx.complete_stage();
      Ok(())
    });
    Ok((logic, NotUsed))
  }
}

/// Sub-fuses a graph of one default stage (when `with_default`) and one `.async` stage on
/// `dispatcher` from a running root. Returns whether it materialized, and the starts of both stages.
fn sub_fuse_graph(with_default: bool, dispatcher: Option<&'static str>) -> (bool, usize, usize) {
  let mut system = ActorSystem::new("SubFusedGraph", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  await_supervisor(&mut system, &materializer);
  let (fused, spawned) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));

  let mut builder = GraphDsl::new();
  if with_default {
    builder.add(Probe(fused.clone()));
  }
  let mut island = GraphFragment::from_stage(Probe(spawned.clone())).async_boundary();
  if let Some(dispatcher) = dispatcher {
    island = island.add_attributes(Attributes::from_attribute(DispatcherAttribute::new(dispatcher)));
  }
  let ((), value) = island.add_to(&mut builder).expect("async island");
  builder.discard(value).expect("discard the value");
  let graph = builder.build_closed().expect("closed graph");

  let (tx, rx) = mpsc::channel();
  let mut root = StageLogic::new(vec![], vec![]);
  root.set_pre_start(move |cx| {
    cx.set_keep_going(true);
    let sub_mat = cx.sub_fusing_materializer().expect("host");
    tx.send(sub_mat.materialize_graph(&graph).is_ok()).expect("report the outcome");
    Ok(())
  });
  let root = GraphInterpreter::new(vec![root], vec![]);
  let _island = materializer.materialize_interpreter(root, None).expect("materialize root");
  system.run_until_idle();
  let materialized = rx.recv().expect("root started");
  (materialized, fused.load(Ordering::SeqCst), spawned.load(Ordering::SeqCst))
}

#[test]
fn sub_fused_graph_starts_its_default_and_its_async_island() {
  assert_eq!(sub_fuse_graph(true, None), (true, 1, 1));
}

#[test]
fn failed_async_island_leaves_no_default_island_in_the_host() {
  assert_eq!(sub_fuse_graph(true, Some("missing-dispatcher")), (false, 0, 1));
}

#[test]
fn explicit_async_island_is_spawned_even_without_a_default_island() {
  assert_eq!(sub_fuse_graph(false, None), (true, 0, 1));
  assert_eq!(sub_fuse_graph(false, Some("missing-dispatcher")), (false, 0, 1));
}

/// Emits `next..=last` and completes.
#[derive(Clone)]
struct Numbers {
  next: i32,
  last: i32,
}

impl OutHandler for Numbers {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.push(OutletId::new(0), self.next).expect("the outlet was pulled");
    self.next += 1;
    if self.next > self.last {
      cx.complete_stage();
    }
    Ok(())
  }
}

impl GraphStage for Numbers {
  type Mat = NotUsed;
  type Shape = Outlet<i32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Outlet<i32> {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _: Vec<usize>,
    outlets: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![], outlets);
    logic.set_out_handler(0, Box::new(self.clone()));
    Ok((logic, NotUsed))
  }
}

/// Collects the elements, and records whether the upstream finished.
#[derive(Clone, Default)]
struct Collect {
  elements: Arc<Mutex<Vec<i32>>>,
  finished: Arc<AtomicBool>,
}

impl InHandler for Collect {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(InletId::new(0))?;
    self.elements.lock().unwrap().push(element);
    cx.pull(InletId::new(0)).expect("the inlet is open");
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.finished.store(true, Ordering::SeqCst);
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for Collect {
  type Mat = NotUsed;
  type Shape = Inlet<i32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Inlet<i32> {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    _: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, vec![]);
    logic.set_pre_start(|cx| {
      cx.pull(InletId::new(0)).expect("the inlet is open");
      Ok(())
    });
    logic.set_in_handler(0, Box::new(self.clone()));
    Ok((logic, NotUsed))
  }
}

#[test]
fn hosted_asynchronous_boundary_preserves_elements_at_low_sync_processing_limits() {
  let numbers: Vec<i32> = (1..=5000).collect();
  for limit in [1, 2, 3, 5, 10, 1000] {
    let mut system = ActorSystem::new("HostedLowLimit", Arc::new(ChannelBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let attributes = Attributes::from_attribute(SyncProcessingLimitAttribute::new(limit));
    let materializer = StreamMaterializer::from_attributes(attributes).with_supervisor(&supervisor);
    await_supervisor(&mut system, &materializer);
    let sink = Collect::default();
    let mut builder = GraphDsl::new();
    let source = GraphFragment::from_stage(Numbers { next: 1, last: 5000 }).async_boundary();
    let (outlet, value) = source.add_to(&mut builder).expect("source island");
    builder.discard(value).expect("discard the value");
    let inlet = builder.add(sink.clone());
    builder.connect(outlet, inlet).expect("cross-island edge");
    materializer.materialize_graph(&builder.build_closed().expect("closed graph")).expect("materialize");
    system.run_until_idle();
    assert!(sink.finished.load(Ordering::SeqCst), "limit {limit}");
    assert_eq!(*sink.elements.lock().unwrap(), numbers, "limit {limit}");
  }
}
