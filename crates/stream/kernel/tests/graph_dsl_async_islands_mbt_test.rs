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

//! 1:1 real-path MBT replay of `crates/stream/kernel/specs/interface/graph_dsl_async_islands_contract.qnt` (#114).

extern crate fraktor_actor;

mod support {
  mod stream_mbt;
  pub(super) use stream_mbt::{load, mismatch, Mismatch, Row};
}

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{GraphDsl, GraphFragment, GraphStage},
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{
    callback::AsyncCallback, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic,
  },
};
use serde::Deserialize;
use support::{load, mismatch, Mismatch, Row};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  InitDownstream,
  InitUpstream,
  DeliverRequestToUpstream,
  UpstreamPushElement,
  UpstreamComplete,
  UpstreamFail,
  DownstreamReceiveElement,
  DownstreamConsumeElement,
  DownstreamReceiveComplete,
  DownstreamReceiveError,
  DownstreamCancelNormal,
  DownstreamFailEarly,
  DeliverCancelToUpstream,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  up_init: bool,
  down_init: bool,
  up_sent: i64,
  up_done: bool,
  up_failed: bool,
  up_cancelled: bool,
  up_cancel_has_cause: bool,
  down_delivered: i64,
  down_completed: bool,
  down_failed: bool,
  down_failed_by_upstream: bool,
  down_cancelled: bool,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Snapshot {
  st: State,
}

#[derive(Clone)]
struct MbtSource(Arc<Mutex<State>>);
impl OutHandler for MbtSource {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    let mut s = self.0.lock().unwrap();
    (s.up_cancelled, s.up_cancel_has_cause) = (true, cause.is_some());
    cx.complete_stage();
    Ok(())
  }
}
impl GraphStage for MbtSource {
  type Shape = Outlet<i32>;
  type Mat = AsyncCallback<Option<bool>>;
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
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), outs);
    logic.set_out_handler(0, Box::new(self.clone()));
    let st = self.0.clone();
    let cb = logic.async_callback(move |cx, cmd: Option<bool>| {
      match cmd {
        | None => {
          let next = i32::try_from(st.lock().unwrap().up_sent + 1).unwrap();
          cx.push(OutletId::new(0), next).map_err(StreamError::from_protocol)?;
          st.lock().unwrap().up_sent += 1;
        },
        | Some(false) => {
          st.lock().unwrap().up_done = true;
          cx.complete_stage();
        },
        | Some(true) => {
          let mut s = st.lock().unwrap();
          (s.up_done, s.up_failed) = (true, true);
          drop(s);
          cx.fail_stage(StreamError::from_message("upstream-boom"));
        },
      }
      Ok(())
    });
    Ok((logic, cb))
  }
}

#[derive(Clone)]
struct MbtSink(Arc<Mutex<State>>);
impl InHandler for MbtSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _: i32 = cx.grab(InletId::new(0))?;
    self.0.lock().unwrap().down_delivered += 1;
    Ok(())
  }
  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().down_completed = true;
    cx.complete_stage();
    Ok(())
  }
  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    let mut s = self.0.lock().unwrap();
    (s.down_failed, s.down_failed_by_upstream) = (true, true);
    drop(s);
    cx.complete_stage();
    Ok(())
  }
}
impl GraphStage for MbtSink {
  type Shape = Inlet<i32>;
  type Mat = AsyncCallback<Option<bool>>;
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
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(ins, Vec::new());
    logic.set_in_handler(0, Box::new(self.clone()));
    let st = self.0.clone();
    let cb = logic.async_callback(move |cx, cmd: Option<bool>| {
      match cmd {
        | None => cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?,
        | Some(false) => {
          st.lock().unwrap().down_cancelled = true;
          cx.cancel(InletId::new(0), None);
          cx.complete_stage();
        },
        | Some(true) => {
          let mut s = st.lock().unwrap();
          (s.down_cancelled, s.down_failed) = (true, true);
          drop(s);
          cx.fail_stage(StreamError::from_message("downstream-early-fail"));
        },
      }
      Ok(())
    });
    Ok((logic, cb))
  }
}

fn replay_trace(rows: &[Row<Action, Snapshot>]) -> Option<Mismatch<Action, Snapshot>> {
  let obs = Arc::new(Mutex::new(State::default()));
  let mut b = GraphDsl::new();
  let (src_out, src_mat) = GraphFragment::from_stage(MbtSource(obs.clone())).async_boundary().add_to(&mut b).unwrap();
  let (sink_in, sink_mat) = b.add_mat_with_attributes(MbtSink(obs.clone()), Attributes::input_buffer(1, 2).unwrap());
  b.connect(src_out, sink_in).unwrap();
  let root = b.combine(src_mat, sink_mat, |s, k| (s, k)).unwrap();
  let closed = b.build(root).unwrap();
  assert_eq!((closed.island_count(), closed.cross_island_edge_count()), (2, 1));
  let (up, down) = (closed.stage_island(0).unwrap(), closed.stage_island(1).unwrap());
  let (mut graph, (src_cb, sink_cb)) = closed.materialize_islands(&MaterializationEnv::empty()).unwrap();
  mismatch(rows, |action| {
    match action {
      | Action::Init => {},
      | Action::InitDownstream => {
        graph.init_island(down);
        obs.lock().unwrap().down_init = true;
      },
      | Action::InitUpstream => {
        graph.init_island(up);
        obs.lock().unwrap().up_init = true;
      },
      | Action::DeliverRequestToUpstream | Action::DeliverCancelToUpstream => {
        graph.step_island(up, if matches!(action, Action::DeliverCancelToUpstream) { 16 } else { 1 }, 64);
      },
      | Action::UpstreamPushElement | Action::UpstreamComplete | Action::UpstreamFail => {
        let is_push = matches!(action, Action::UpstreamPushElement);
        src_cb.invoke((!is_push).then_some(matches!(action, Action::UpstreamFail)));
        if is_push {
          graph.step_island(up, 1, 16);
        } else {
          while !obs.lock().unwrap().up_done && graph.step_island(up, 1, 16) > 0 {}
        }
      },
      | Action::DownstreamReceiveElement | Action::DownstreamReceiveComplete | Action::DownstreamReceiveError => {
        graph.step_island(down, 1, 16);
      },
      | Action::DownstreamConsumeElement => {
        let before = obs.lock().unwrap().down_delivered;
        sink_cb.invoke(None);
        while obs.lock().unwrap().down_delivered == before && graph.step_island(down, 1, 1) > 0 {}
      },
      | Action::DownstreamCancelNormal | Action::DownstreamFailEarly => {
        sink_cb.invoke(Some(matches!(action, Action::DownstreamFailEarly)));
        graph.step_island(down, 1, 16);
      },
    }
    Snapshot { st: obs.lock().unwrap().clone() }
  })
}

#[test]
fn graph_dsl_async_islands_runs_replay() {
  let traces = load::<Action, Snapshot>(include_str!("graph_dsl_async_islands_traces.json"));
  assert_eq!(traces.len(), 4);
  for (name, rows) in traces {
    let err = replay_trace(&rows);
    assert!(err.is_none(), "positive replay failed for {name}: {err:?}");
  }
}

#[test]
fn graph_dsl_async_islands_rejects_broken_modes() {
  let complete = load::<Action, Snapshot>(include_str!("graph_dsl_async_islands_complete_before_drain_traces.json"));
  let m = replay_trace(&complete["normalDrainAndCompleteTest"]).expect("complete_before_drain must diverge");
  assert_eq!((m.step, m.action), (14, Action::DownstreamReceiveComplete));
  assert!(m.expected.st.down_completed && !m.actual.st.down_completed && m.actual.st.down_delivered == 2);

  let cancel = load::<Action, Snapshot>(include_str!("graph_dsl_async_islands_lose_cancel_cause_traces.json"));
  let m = replay_trace(&cancel["downstreamErrorBeforeUpstreamInitTest"]).expect("lose_cancel_cause must diverge");
  assert_eq!((m.step, m.action), (4, Action::DeliverCancelToUpstream));
  assert!(!m.expected.st.up_cancel_has_cause && m.actual.st.up_cancel_has_cause && m.actual.st.up_cancelled);
}
