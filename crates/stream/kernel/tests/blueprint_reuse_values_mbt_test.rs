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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/blueprint_reuse_values_contract.qnt` (#107).

extern crate fraktor_actor;

mod support {
  mod stream_mbt;
  mod test_system;

  pub(super) use stream_mbt::{load, mismatch};
  pub(super) use test_system::TestSystem;
}

use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, FailureMatcher},
  error::StreamError,
  graph_ops::{ClosedGraph, GraphDsl, GraphStage},
  operators::{OverflowStrategy, SourceStage},
  shape::{Inlet, Outlet},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use serde::Deserialize;
use support::{load, mismatch, TestSystem};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  CreateSlot0,
  MapSideBranch,
  DiscardSideBranch,
  CreateDownstream,
  TakeRoot,
  MaterializeRunA,
  MaterializeRunB,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  pc: usize,
  s0_full: bool,
  s1_full: bool,
  s2_full: bool,
  double_take: bool,
  side_ran: bool,
  downstream_saw_side: bool,
  run_a_started: bool,
  run_b_started: bool,
  root_a: usize,
  root_b: usize,
  reg_env_a: usize,
  reg_env_b: usize,
  next_id: usize,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Snapshot {
  st: State,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SideEvent {
  CreatedSlot0,
  MappedSideBranch,
  DiscardedSideBranch,
  CreatedDownstream(bool),
}

struct SideDropGuard(Arc<Mutex<Vec<SideEvent>>>);

impl Drop for SideDropGuard {
  fn drop(&mut self) {
    self.0.lock().unwrap().push(SideEvent::DiscardedSideBranch);
  }
}

struct SideProbeSource(Arc<Mutex<Vec<SideEvent>>>);

impl GraphStage for SideProbeSource {
  type Mat = NotUsed;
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
    self.0.lock().unwrap().push(SideEvent::CreatedSlot0);
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_out_handler(0, Box::new(Idle));
    Ok((logic, NotUsed))
  }
}

struct DownstreamObserverSink {
  flag: Arc<AtomicBool>,
  events: Arc<Mutex<Vec<SideEvent>>>,
}

impl GraphStage for DownstreamObserverSink {
  type Mat = bool;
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
    let saw_side = self.flag.load(Ordering::SeqCst);
    self.events.lock().unwrap().push(SideEvent::CreatedDownstream(saw_side));
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_in_handler(0, Box::new(Idle));
    Ok((logic, saw_side))
  }
}

struct Idle;

impl OutHandler for Idle {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl InHandler for Idle {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct EnvActorSource {
  inner: ActorRefSource<i32>,
  counter: Arc<AtomicUsize>,
}

impl GraphStage for EnvActorSource {
  type Mat = (usize, String);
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
    _inputs: Vec<usize>,
    outputs: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (logic, actor_ref) = self.inner.create_logic_and_materialized_value(outputs[0], cx)?;
    let id = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
    Ok((logic, (id, actor_ref.path().parent().to_string())))
  }
}

struct DummySink;

impl GraphStage for DummySink {
  type Mat = NotUsed;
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
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_in_handler(0, Box::new(Idle));
    Ok((logic, NotUsed))
  }
}

struct Harness {
  _sys_a: ActorSystem,
  _sys_b: ActorSystem,
  sup_a: StreamSupervisor,
  sup_b: StreamSupervisor,
  side_ran_flag: Arc<AtomicBool>,
  side_events: Arc<Mutex<Vec<SideEvent>>>,
  observed_events: Vec<SideEvent>,
  observed_root: Option<bool>,
  side_graph: ClosedGraph<bool>,
  env_graph: ClosedGraph<(usize, String)>,
  state: State,
}

impl Harness {
  fn new() -> Self {
    let (sys_a, sup_a) = TestSystem::start("blueprint-values-mbt-a");
    let (sys_b, sup_b) = TestSystem::start("blueprint-values-mbt-b");
    let side_ran_flag = Arc::new(AtomicBool::new(false));
    let side_events = Arc::new(Mutex::new(Vec::new()));
    let mut b = GraphDsl::new();
    let (src, src_mat) = b.add_mat(SideProbeSource(side_events.clone()));
    let flag = side_ran_flag.clone();
    let events_for_map = side_events.clone();
    let side_mat = b
      .map(src_mat, move |NotUsed| {
        flag.store(true, Ordering::SeqCst);
        events_for_map.lock().unwrap().push(SideEvent::MappedSideBranch);
        SideDropGuard(events_for_map.clone())
      })
      .unwrap();
    b.discard(side_mat).unwrap();
    let (sink, sink_mat) =
      b.add_mat(DownstreamObserverSink { flag: side_ran_flag.clone(), events: side_events.clone() });
    b.connect(src, sink).unwrap();
    let side_graph = b.build(sink_mat).unwrap();

    let mut eb = GraphDsl::new();
    let env_src = EnvActorSource {
      inner: ActorRefSource::new(CompletionMatcher::empty(), FailureMatcher::empty(), 4, OverflowStrategy::Fail),
      counter: Arc::new(AtomicUsize::new(0)),
    };
    let (es, es_mat) = eb.add_mat(env_src);
    let ed = eb.add(DummySink);
    eb.connect(es, ed).unwrap();
    let env_graph = eb.build(es_mat).unwrap();

    Self {
      _sys_a: sys_a,
      _sys_b: sys_b,
      sup_a,
      sup_b,
      side_ran_flag,
      side_events,
      observed_events: Vec::new(),
      observed_root: None,
      side_graph,
      env_graph,
      state: State { next_id: 1, ..State::default() },
    }
  }

  fn apply(&mut self, action: Action) -> Snapshot {
    match action {
      | Action::Init => *self = Self::new(),
      | Action::CreateSlot0 => {
        self.side_ran_flag.store(false, Ordering::SeqCst);
        self.side_events.lock().unwrap().clear();
        let (_interp, saw_side) = self.side_graph.materialize(&MaterializationEnv::empty()).unwrap();
        self.observed_events = self.side_events.lock().unwrap().clone();
        self.observed_root = Some(saw_side);
        self.state.pc = 1;
        self.state.s0_full = self.observed_events.contains(&SideEvent::CreatedSlot0);
      },
      | Action::MapSideBranch => {
        let side_ran =
          self.observed_events.contains(&SideEvent::MappedSideBranch) && self.side_ran_flag.load(Ordering::SeqCst);
        self.state.pc = 2;
        self.state.s0_full = false;
        self.state.s1_full = side_ran;
        self.state.side_ran = side_ran;
      },
      | Action::DiscardSideBranch => {
        let discard_positions: Vec<usize> = self
          .observed_events
          .iter()
          .enumerate()
          .filter_map(|(idx, event)| matches!(event, SideEvent::DiscardedSideBranch).then_some(idx))
          .collect();
        let downstream_pos =
          self.observed_events.iter().position(|event| matches!(event, SideEvent::CreatedDownstream(_)));
        let discarded_once_before_downstream =
          discard_positions.len() == 1 && downstream_pos.is_some_and(|pos| discard_positions[0] < pos);
        assert_eq!(
          self.observed_events,
          vec![
            SideEvent::CreatedSlot0,
            SideEvent::MappedSideBranch,
            SideEvent::DiscardedSideBranch,
            SideEvent::CreatedDownstream(true),
          ]
        );
        self.state.pc = 3;
        self.state.s1_full = !discarded_once_before_downstream;
      },
      | Action::CreateDownstream => {
        let saw_side = self
          .observed_events
          .iter()
          .find_map(|event| match event {
            | SideEvent::CreatedDownstream(saw) => Some(*saw),
            | _ => None,
          })
          .unwrap_or(false);
        self.state.pc = 4;
        self.state.s2_full = self.observed_root.is_some();
        self.state.downstream_saw_side = saw_side;
      },
      | Action::TakeRoot => {
        let _root = self.observed_root.take();
        self.state.pc = 5;
        self.state.s2_full = self.observed_root.is_some();
      },
      | Action::MaterializeRunA => {
        let env = MaterializationEnv::empty().with_supervisor(self.sup_a.clone());
        let (_interp, (id, parent)) = self.env_graph.materialize(&env).unwrap();
        self.state.run_a_started = true;
        self.state.root_a = id;
        self.state.reg_env_a = if parent == self.sup_a.actor_ref().path().to_string() { 1 } else { 2 };
        self.state.next_id = id + 1;
      },
      | Action::MaterializeRunB => {
        let env = MaterializationEnv::empty().with_supervisor(self.sup_b.clone());
        let (_interp, (id, parent)) = self.env_graph.materialize(&env).unwrap();
        self.state.run_b_started = true;
        self.state.root_b = id;
        self.state.reg_env_b = if parent == self.sup_b.actor_ref().path().to_string() { 2 } else { 1 };
        self.state.next_id = id + 1;
      },
    }
    Snapshot { st: self.state.clone() }
  }
}

#[test]
fn blueprint_reuse_values_runs_replay() {
  for (run, rows) in load::<Action, Snapshot>(include_str!("blueprint_reuse_values_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn blueprint_reuse_values_rejects_broken_modes() {
  let traces = load::<Action, Snapshot>(include_str!("blueprint_reuse_values_branch_runs_root_only_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["discardedBranchTest"], |a| harness.apply(a)).expect("must diverge");
  assert_eq!(
    (diff.step, diff.action, diff.actual.st.side_ran, diff.expected.st.side_ran),
    (2, Action::MapSideBranch, true, false)
  );

  let traces = load::<Action, Snapshot>(include_str!("blueprint_reuse_values_run_isolation_shared_slots_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["runIsolationTest"], |a| harness.apply(a)).expect("must diverge");
  assert_eq!(
    (diff.step, diff.action, diff.actual.st.root_b, diff.expected.st.root_b),
    (2, Action::MaterializeRunB, 2, 1)
  );

  let traces = load::<Action, Snapshot>(include_str!("blueprint_reuse_values_run_isolation_fixed_env_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["runIsolationTest"], |a| harness.apply(a)).expect("must diverge");
  assert_eq!(
    (diff.step, diff.action, diff.actual.st.reg_env_b, diff.expected.st.reg_env_b),
    (2, Action::MaterializeRunB, 2, 1)
  );
}
