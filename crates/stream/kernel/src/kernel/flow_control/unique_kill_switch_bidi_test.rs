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

//! Kernel unit tests for [`KillSwitches::single_bidi`] and [`SharedKillSwitch::flow_bidi`].

extern crate std;

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
  sync::Arc,
  vec,
  vec::Vec,
};
use std::sync::Mutex;

use super::super::{KillSwitch, KillSwitches};
use crate::kernel::{
  error::StreamError,
  graph_ops::{BidiFlow, GraphDsl, GraphStage},
  interpreter::GraphInterpreter,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const LIMIT: usize = 10_000;

#[derive(Default)]
struct ChannelLog<T> {
  received: Vec<T>,
  completed: bool,
  failed: Option<String>,
  cancelled: bool,
}

type SharedLog<T> = Arc<Mutex<ChannelLog<T>>>;

struct ManualSource<T>(SharedLog<T>);

impl<T: Send + 'static> OutHandler for ManualSource<T> {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.0.lock().expect("log").cancelled = true;
    Ok(())
  }
}

impl<T: Send + 'static> GraphStage for ManualSource<T> {
  type Mat = NotUsed;
  type Shape = Outlet<T>;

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
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_out_handler(0, Box::new(ManualSource(self.0.clone())));
    Ok((logic, NotUsed))
  }
}

struct ManualSink<T>(SharedLog<T>);

impl<T: Send + 'static> InHandler for ManualSink<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(InletId::new(0))?;
    self.0.lock().expect("log").received.push(element);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("log").completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("log").failed = Some(format!("{error}"));
    Ok(())
  }
}

impl<T: Send + 'static> GraphStage for ManualSink<T> {
  type Mat = NotUsed;
  type Shape = Inlet<T>;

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
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_in_handler(0, Box::new(ManualSink(self.0.clone())));
    Ok((logic, NotUsed))
  }
}

struct BidiHarness<M> {
  interpreter: GraphInterpreter,
  mat: M,
  src1: usize,
  snk1: usize,
  src2: usize,
  snk2: usize,
  top_log: SharedLog<i32>,
  bottom_log: SharedLog<String>,
}

fn build_bidi<M: Send + 'static>(bidi: BidiFlow<i32, i32, String, String, M>) -> BidiHarness<M> {
  let top_log = SharedLog::<i32>::default();
  let bottom_log = SharedLog::<String>::default();
  let mut b = GraphDsl::new();
  let src1 = b.add(ManualSource(top_log.clone()));
  let snk1 = b.add(ManualSink(top_log.clone()));
  let src2 = b.add(ManualSource(bottom_log.clone()));
  let snk2 = b.add(ManualSink(bottom_log.clone()));
  let (shape, mat) = bidi.add_to(&mut b).expect("embed bidi");
  b.connect(src1, shape.top().inlet()).unwrap();
  b.connect(shape.top().outlet(), snk1).unwrap();
  b.connect(src2, shape.bottom().inlet()).unwrap();
  b.connect(shape.bottom().outlet(), snk2).unwrap();
  let (mut interpreter, mat) = b.build(mat).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  interpreter.init();
  interpreter.execute(LIMIT);
  BidiHarness {
    interpreter,
    mat,
    src1: src1.stage(),
    snk1: snk1.stage(),
    src2: src2.stage(),
    snk2: snk2.stage(),
    top_log,
    bottom_log,
  }
}

#[test]
fn single_bidi_passes_both_directions_independently_and_shuts_down_both() {
  let mut h = build_bidi(BidiFlow::from_stage(KillSwitches::single_bidi::<i32, String>()));

  h.interpreter.with_stage_context(h.snk1, |cx| cx.pull(InletId::new(0)).unwrap());
  h.interpreter.execute(LIMIT);
  h.interpreter.with_stage_context(h.src1, |cx| cx.push(OutletId::new(0), 7_i32).unwrap());
  h.interpreter.execute(LIMIT);

  h.interpreter.with_stage_context(h.snk2, |cx| cx.pull(InletId::new(0)).unwrap());
  h.interpreter.execute(LIMIT);
  h.interpreter.with_stage_context(h.src2, |cx| cx.push(OutletId::new(0), String::from("ok")).unwrap());
  h.interpreter.execute(LIMIT);

  assert_eq!(h.top_log.lock().unwrap().received, vec![7]);
  assert_eq!(h.bottom_log.lock().unwrap().received, vec![String::from("ok")]);

  // Independent completion of channel 1 leaves channel 2 open.
  h.interpreter.with_stage_context(h.src1, |cx| cx.complete(OutletId::new(0)));
  h.interpreter.execute(LIMIT);
  assert!(h.top_log.lock().unwrap().completed);
  assert!(!h.bottom_log.lock().unwrap().completed);
  assert!(!h.bottom_log.lock().unwrap().cancelled);

  // Triggering shutdown terminates the remaining direction cleanly.
  h.mat.shutdown();
  h.interpreter.run_async_inputs(usize::MAX, LIMIT);
  assert!(h.bottom_log.lock().unwrap().completed);
  assert!(h.bottom_log.lock().unwrap().cancelled);
  assert!(h.interpreter.is_completed());
}

#[test]
fn single_bidi_abort_fails_both_directions_and_cancels_both_upstreams() {
  let mut h = build_bidi(BidiFlow::from_stage(KillSwitches::single_bidi::<i32, String>()));

  h.mat.abort(StreamError::from_message("bidi-boom"));
  h.interpreter.run_async_inputs(usize::MAX, LIMIT);

  assert_eq!(h.top_log.lock().unwrap().failed.as_deref(), Some("bidi-boom"));
  assert_eq!(h.bottom_log.lock().unwrap().failed.as_deref(), Some("bidi-boom"));
  assert!(h.top_log.lock().unwrap().cancelled);
  assert!(h.bottom_log.lock().unwrap().cancelled);
  assert!(h.interpreter.is_completed());
}

#[test]
fn shared_flow_bidi_controls_multiple_materializations_and_unregisters_on_stop() {
  let switch = KillSwitches::shared("bidi-shared");
  assert_eq!(switch.flow_bidi::<i32, String>().to_string(), "SharedKillSwitchBidi(switch: bidi-shared)");

  let mut h1 = build_bidi(BidiFlow::from_stage(switch.flow_bidi::<i32, String>()));
  let mut h2 = build_bidi(BidiFlow::from_stage(switch.flow_bidi::<i32, String>()));
  assert_eq!(h1.mat, switch);
  assert_eq!(h2.mat, switch);
  assert_eq!(switch.termination_signal().listener_count(), 2);

  switch.shutdown();
  h1.interpreter.run_async_inputs(usize::MAX, LIMIT);
  h2.interpreter.run_async_inputs(usize::MAX, LIMIT);

  assert!(h1.top_log.lock().unwrap().completed);
  assert!(h1.bottom_log.lock().unwrap().completed);
  assert!(h2.top_log.lock().unwrap().completed);
  assert!(h2.bottom_log.lock().unwrap().completed);
  assert_eq!(switch.termination_signal().listener_count(), 0);

  // Materializing after shutdown completes both directions immediately.
  let h3 = build_bidi(BidiFlow::from_stage(switch.flow_bidi::<i32, String>()));
  assert!(h3.top_log.lock().unwrap().completed);
  assert!(h3.bottom_log.lock().unwrap().completed);
  assert!(h3.top_log.lock().unwrap().cancelled);
  assert!(h3.bottom_log.lock().unwrap().cancelled);
}
