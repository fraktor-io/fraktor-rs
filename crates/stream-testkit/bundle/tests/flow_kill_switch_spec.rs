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

//! Port of `stream-tests/.../scaladsl/FlowKillSwitchSpec.scala` (#1896, stage 8B).
//!
//! `TestSource.probe` and `TestSink.probe` become a [`LinearStreamProbe`], which runs the
//! stages' queued async inputs before each expectation, as the island actor runs its
//! `AsyncInput` messages. `expectNoMessage(100.millis)` checks that nothing is pending after
//! those callbacks ran. A switch here is created together with the flow it ends, so the
//! materialized value of `viaMat(KillSwitches.single)(Keep.both)` is the second element of
//! [`KillSwitches::single`]. The `pending` case of the original (`use its name on the
//! flows it hands out`) stays pending under #1896.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  flow_control::{KillSwitch, KillSwitches, SharedKillSwitch, UniqueKillSwitch},
  graph_ops::{junction::Merge, BidiFlow, GraphDsl, GraphStage, StageRef, TypedFlow},
  operators::{recover::RecoverStage, sink::OnCompleteSink, FlowStage},
  shape::{FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{
  graph::{GraphSeqSink, GraphSinkProbe, GraphSourceProbe, InterpreterTestEvent},
  LinearStreamProbe,
};

const LIMIT: usize = 10_000;

#[derive(Debug)]
struct Te(&'static str);

impl fmt::Display for Te {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Te {}

fn te(message: &'static str) -> StreamError {
  StreamError::from_error(Te(message))
}

fn assert_te(error: &StreamError, message: &str) {
  assert_eq!(error.downcast_ref::<Te>().map(|te| te.0), Some(message), "unexpected error {error}");
}

struct DiscardMat<F>(F);

impl<F: FlowStage> FlowStage for DiscardMat<F> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (logic, _) = self.0.create_logic_and_materialized_value(in_conn, out_conn, cx)?;
    Ok((logic, NotUsed))
  }
}

fn manual<T: fmt::Debug + PartialEq + Send + 'static>(
  operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>,
) -> LinearStreamProbe<T, T> {
  LinearStreamProbe::manual(operators, &Attributes::none())
}

fn single_probe() -> (LinearStreamProbe<i32, i32>, UniqueKillSwitch) {
  LinearStreamProbe::manual_flow(&KillSwitches::single::<i32>(), &Attributes::none())
}

fn shared_flow<T: Send + 'static>(switch: &SharedKillSwitch) -> Arc<dyn FlowStage<Mat = NotUsed>> {
  Arc::new(DiscardMat(switch.flow::<T>()))
}

/// `Sink.ignore` with its materialized `Future[Done]` observed as an outcome slot.
type Outcome = Arc<Mutex<Option<Result<(), String>>>>;

// --- A UniqueKillSwitch must ---

#[test]
fn unique_kill_switch_must_stop_a_stream_if_requested() {
  let (mut probe, switch) = single_probe();
  probe.request(1).send_next(1).expect_next(1);

  switch.shutdown();
  probe.expect_cancellation();
  probe.expect_complete();
}

#[test]
fn unique_kill_switch_must_fail_a_stream_if_requested() {
  let (mut probe, switch) = single_probe();
  probe.request(1).send_next(1).expect_next(1);

  switch.abort(te("Abort"));
  probe.expect_cancellation();
  assert_te(&probe.expect_error(), "Abort");
}

#[test]
fn unique_kill_switch_must_work_if_used_multiple_times_in_a_flow() {
  let events: Arc<Mutex<Vec<InterpreterTestEvent>>> = Arc::new(Mutex::new(Vec::new()));
  let mut b = GraphDsl::new();
  let src = b.add(GraphSourceProbe::<i32>::new("src", events.clone()));
  let single_blueprint = StageRef::from(TypedFlow::new(KillSwitches::single::<i32>()));
  let (ks1, sw1) = b.add_mat::<TypedFlow<_>>(single_blueprint.clone());
  let recover = b.add(TypedFlow::new(RecoverStage::<i32>::new(|error| error.downcast_ref::<Te>().map(|_| -1))));
  let (ks2, sw2) = b.add_mat::<TypedFlow<_>>(single_blueprint);
  let sink = b.add(GraphSinkProbe::<i32>::new("sink", events.clone()));
  b.connect(src, ks1.inlet()).unwrap();
  b.connect(ks1.outlet(), recover.inlet()).unwrap();
  b.connect(recover.outlet(), ks2.inlet()).unwrap();
  b.connect(ks2.outlet(), sink).unwrap();
  let both = b.combine(sw1, sw2, |s1, s2| (s1, s2)).unwrap();
  let (mut interpreter, (switch1, switch2)) = b.build(both).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  interpreter.init();
  interpreter.execute(LIMIT);

  interpreter.with_stage_context(sink.stage(), |cx| cx.pull(InletId::new(0)).unwrap());
  interpreter.execute(LIMIT);
  interpreter.with_stage_context(src.stage(), |cx| cx.push(OutletId::new(0), 1_i32).unwrap());
  interpreter.execute(LIMIT);
  assert!(events.lock().unwrap().contains(&InterpreterTestEvent::OnNext("sink".into(), "1".into())));

  switch1.abort(te("Abort"));
  interpreter.run_async_inputs(usize::MAX, LIMIT);
  assert!(events.lock().unwrap().iter().any(|e| matches!(e, InterpreterTestEvent::Cancel(label, _) if label == "src")));

  interpreter.with_stage_context(sink.stage(), |cx| cx.pull(InletId::new(0)).unwrap());
  interpreter.execute(LIMIT);
  assert!(events.lock().unwrap().contains(&InterpreterTestEvent::OnNext("sink".into(), "-1".into())));

  switch2.shutdown();
  interpreter.run_async_inputs(usize::MAX, LIMIT);
  assert!(events.lock().unwrap().contains(&InterpreterTestEvent::OnComplete("sink".into())));
}

#[test]
fn unique_kill_switch_must_ignore_completion_after_already_completed() {
  let (mut probe, switch) = single_probe();

  switch.shutdown();
  probe.expect_cancellation();
  probe.expect_complete();

  switch.abort(te("Won't happen"));
  probe.expect_no_upstream_message();
  probe.expect_no_message();
}

// --- A SharedKillSwitches must ---

#[test]
fn shared_kill_switch_must_stop_a_stream_if_requested() {
  let switch = KillSwitches::shared("switch");
  let mut probe = manual::<i32>(vec![shared_flow::<i32>(&switch)]);
  probe.request(1).send_next(1).expect_next(1);

  switch.shutdown();
  probe.expect_cancellation();
  probe.expect_complete();
}

#[test]
fn shared_kill_switch_must_fail_a_stream_if_requested() {
  let switch = KillSwitches::shared("switch");
  let mut probe = manual::<i32>(vec![shared_flow::<i32>(&switch)]);
  probe.request(1).send_next(1).expect_next(1);

  switch.abort(te("Abort"));
  probe.expect_cancellation();
  assert_te(&probe.expect_error(), "Abort");
}

#[test]
fn shared_kill_switch_must_pass_through_all_elements_unmodified() {
  let switch = KillSwitches::shared("switch");
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements((1..=100).collect(), vec![shared_flow::<i32>(&switch)]);
  assert_eq!(probe.run_to_seq().unwrap(), (1..=100).collect::<Vec<_>>());
}

fn two_typed_streams(switch: &SharedKillSwitch) -> (LinearStreamProbe<i32, i32>, LinearStreamProbe<String, String>) {
  let mut probe1 = manual::<i32>(vec![shared_flow::<i32>(switch)]);
  let mut probe2 = manual::<String>(vec![shared_flow::<String>(switch)]);
  probe1.request(1).send_next(1).expect_next(1);
  probe2.request(2).send_next("A".into()).send_next("B".into());
  probe2.expect_next_n(["A".to_string(), "B".to_string()]);
  (probe1, probe2)
}

#[test]
fn shared_kill_switch_must_provide_a_flow_that_if_materialized_multiple_times_with_multiple_types_stops_all_streams_if_requested(
) {
  let switch = KillSwitches::shared("switch");
  let (mut probe1, mut probe2) = two_typed_streams(&switch);

  switch.shutdown();
  probe1.expect_cancellation();
  probe2.expect_cancellation();
  probe1.expect_complete();
  probe2.expect_complete();
}

#[test]
fn shared_kill_switch_must_provide_a_flow_that_if_materialized_multiple_times_with_multiple_types_fails_all_streams_if_requested(
) {
  let switch = KillSwitches::shared("switch");
  let (mut probe1, mut probe2) = two_typed_streams(&switch);

  switch.abort(te("Abort"));
  probe1.expect_cancellation();
  probe2.expect_cancellation();
  assert_te(&probe1.expect_error(), "Abort");
  assert_te(&probe2.expect_error(), "Abort");
}

#[test]
fn shared_kill_switch_must_ignore_subsequent_aborts_and_shutdowns_after_shutdown() {
  let switch = KillSwitches::shared("switch");
  let mut probe = manual::<i32>(vec![shared_flow::<i32>(&switch)]);
  probe.request(1).send_next(1).expect_next(1);

  switch.shutdown();
  probe.expect_cancellation();
  probe.expect_complete();

  switch.shutdown();
  probe.expect_no_upstream_message();
  probe.expect_no_message();

  switch.abort(te("Abort"));
  probe.expect_no_upstream_message();
  probe.expect_no_message();
}

#[test]
fn shared_kill_switch_must_ignore_subsequent_aborts_and_shutdowns_after_abort() {
  let switch = KillSwitches::shared("switch");
  let mut probe = manual::<i32>(vec![shared_flow::<i32>(&switch)]);
  probe.request(1).send_next(1).expect_next(1);

  switch.abort(te("Abort"));
  probe.expect_cancellation();
  assert_te(&probe.expect_error(), "Abort");

  switch.shutdown();
  probe.expect_no_upstream_message();
  probe.expect_no_message();

  switch.abort(te("Abort_Late"));
  probe.expect_no_upstream_message();
  probe.expect_no_message();
}

#[test]
fn shared_kill_switch_must_complete_immediately_flows_materialized_after_switch_shutdown() {
  let switch = KillSwitches::shared("switch");
  switch.shutdown();

  let mut probe = manual::<i32>(vec![shared_flow::<i32>(&switch)]);
  probe.expect_cancellation();
  probe.expect_complete();
}

#[test]
fn shared_kill_switch_must_fail_immediately_flows_materialized_after_switch_failure() {
  let switch = KillSwitches::shared("switch");
  switch.abort(te("Abort"));

  let mut probe = manual::<i32>(vec![shared_flow::<i32>(&switch)]);
  probe.expect_cancellation();
  assert_te(&probe.expect_error(), "Abort");
}

#[test]
fn shared_kill_switch_must_should_not_cause_problems_if_switch_is_shutdown_after_flow_completed_normally() {
  let switch = KillSwitches::shared("switch");
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements((1..=10).collect(), vec![shared_flow::<i32>(&switch)]);
  assert_eq!(probe.run_to_seq().unwrap(), (1..=10).collect::<Vec<_>>());
  assert_eq!(switch.termination_signal().listener_count(), 0, "the finished flow unregistered");

  switch.shutdown();
  assert_eq!(probe.run_async_inputs(), 0);
}

#[test]
fn shared_kill_switch_must_provide_flows_that_materialize_to_its_owner_kill_switch() {
  let switch = KillSwitches::shared("switch");
  let mut b = GraphDsl::new();
  let maybe = b.add(GraphSourceProbe::<i32>::new("maybe", Arc::new(Mutex::new(Vec::new()))));
  let (flow, owner) = b.add_mat::<TypedFlow<_>>(TypedFlow::new(switch.flow::<i32>()));
  let (sink, completion) = b.add_mat(GraphSeqSink::<i32>::new());
  b.connect(maybe, flow.inlet()).unwrap();
  b.connect(flow.outlet(), sink).unwrap();
  let both = b.combine(owner, completion, |owner, completion| (owner, completion)).unwrap();
  let graph = b.build(both).unwrap();
  let (mut interpreter, (switch2, completion)) = graph.materialize(&MaterializationEnv::empty()).unwrap();
  interpreter.init();
  interpreter.execute(LIMIT);

  assert_eq!(switch2, switch, "the materialized value is the owner itself");
  assert_eq!(completion.terminal(), None);
  switch2.shutdown();
  interpreter.run_async_inputs(usize::MAX, LIMIT);
  assert_eq!(completion.terminal(), Some(Ok(())));
  assert!(interpreter.is_completed());
}

#[test]
fn a_cloned_shared_kill_switch_stops_its_flow() {
  let switch = KillSwitches::shared("switch");
  let outcome: Outcome = Arc::new(Mutex::new(None));
  let slot = outcome.clone();
  let sink = OnCompleteSink::<i32>::new(move |result| {
    *slot.lock().unwrap() = Some(result.map_err(|error| error.to_string()));
  });
  let flow = shared_flow::<i32>(&switch);
  let shutdown_switch = switch.clone();
  let (mut probe, _) = LinearStreamProbe::<i32, i32>::manual_to_sink(vec![flow], &sink, &Attributes::none());

  shutdown_switch.shutdown();
  probe.run_async_inputs();
  assert_eq!(*outcome.lock().unwrap(), Some(Ok(())));
}

#[test]
fn shared_kill_switch_must_not_affect_streams_corresponding_to_another_kill_switch() {
  let switch1 = KillSwitches::shared("switch");
  let switch2 = KillSwitches::shared("switch");
  assert_ne!(switch1, switch2);

  let mut probe1 = manual::<i32>(vec![shared_flow::<i32>(&switch1)]);
  let mut probe2 = manual::<i32>(vec![shared_flow::<i32>(&switch2)]);
  probe1.request(1).send_next(1).expect_next(1);
  probe2.request(1).send_next(2).expect_next(2);
  // `TestPublisher.sendNext` consumes the request it answers; the probe leaves it logged.
  probe1.expect_request();
  probe2.expect_request();

  switch1.shutdown();
  probe1.expect_cancellation();
  probe1.expect_complete();
  probe2.expect_no_upstream_message();
  probe2.expect_no_message();

  switch2.abort(te("Abort"));
  probe1.expect_no_upstream_message();
  probe1.expect_no_message();
  probe2.expect_cancellation();
  assert_te(&probe2.expect_error(), "Abort");
}

/// `Source.maybe[Int]`: never emits and never completes on its own.
struct MaybeSource;

struct SilentOut;

impl OutHandler for SilentOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl GraphStage for MaybeSource {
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
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_out_handler(0, Box::new(SilentOut));
    Ok((logic, NotUsed))
  }
}

/// A flow stage added to a `GraphDsl`.
struct Via(Arc<dyn FlowStage<Mat = NotUsed>>);

impl GraphStage for Via {
  type Mat = NotUsed;
  type Shape = FlowShape<i32, i32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(in_connections[0], out_connections[0], cx)
  }
}

/// `TestSink.probe` that records completion and has demand from the start.
struct CompletionSink(Arc<Mutex<bool>>);

struct CompletionIn(Arc<Mutex<bool>>);

impl InHandler for CompletionIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _element: i32 = cx.grab(InletId::new(0))?;
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    *self.0.lock().unwrap() = true;
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for CompletionSink {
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
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_in_handler(0, Box::new(CompletionIn(self.0.clone())));
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    Ok((logic, NotUsed))
  }
}

#[test]
fn shared_kill_switch_must_allow_using_multiple_kill_switch_in_one_graph() {
  let switch1 = KillSwitches::shared("switch");
  let switch2 = KillSwitches::shared("switch");
  let completed = Arc::new(Mutex::new(false));

  let mut b = GraphDsl::new();
  let merge = b.add(Merge::<i32>::new(2, false).unwrap());
  let sink = b.add(CompletionSink(completed.clone()));
  for switch in [&switch1, &switch2] {
    let source = b.add(MaybeSource);
    let via = b.add(Via(shared_flow::<i32>(switch)));
    b.connect(source, via.inlet()).unwrap();
    b.connect(via.outlet(), merge.in_port(usize::from(switch == &switch2))).unwrap();
  }
  b.connect(merge.outlet(), sink).unwrap();
  let (mut interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  interpreter.init();
  interpreter.execute(LIMIT);
  interpreter.run_async_inputs(usize::MAX, LIMIT);
  assert!(!*completed.lock().unwrap());

  switch1.shutdown();
  interpreter.run_async_inputs(usize::MAX, LIMIT);
  assert!(!*completed.lock().unwrap());

  switch2.shutdown();
  interpreter.run_async_inputs(usize::MAX, LIMIT);
  assert!(*completed.lock().unwrap());
}

// Upstream `FlowKillSwitchSpec.scala:309-316` is `pending`; this asserts
// `KillSwitch.scala:292,297`.
#[test]
fn shared_kill_switch_names_itself_and_the_flows_it_hands_out() {
  let switch = KillSwitches::shared("mySwitchName");
  assert_eq!(switch.to_string(), "KillSwitch(mySwitchName)");
  assert_eq!(switch.flow::<i32>().to_string(), "SharedKillSwitchFlow(switch: mySwitchName)");
  assert_eq!(switch.flow_bidi::<i32, String>().to_string(), "SharedKillSwitchBidi(switch: mySwitchName)");
}

// --- A Bidi KillSwitch (`KillSwitches.singleBidi` / `SharedKillSwitch.flowBidi`) must ---

#[test]
fn single_bidi_kill_switch_must_stop_both_directions_and_isolate_independent_materializations() {
  let blueprint = BidiFlow::from_stage(KillSwitches::single_bidi::<i32, String>());
  let events: Arc<Mutex<Vec<InterpreterTestEvent>>> = Arc::new(Mutex::new(Vec::new()));

  let mut b = GraphDsl::new();
  let src_a1 = b.add(GraphSourceProbe::<i32>::new("src_a1", events.clone()));
  let snk_a1 = b.add(GraphSinkProbe::<i32>::new("snk_a1", events.clone()));
  let src_a2 = b.add(GraphSourceProbe::<String>::new("src_a2", events.clone()));
  let snk_a2 = b.add(GraphSinkProbe::<String>::new("snk_a2", events.clone()));
  let (bidi_a, sw_a) = blueprint.add_to(&mut b).unwrap();
  b.connect(src_a1, bidi_a.top().inlet()).unwrap();
  b.connect(bidi_a.top().outlet(), snk_a1).unwrap();
  b.connect(src_a2, bidi_a.bottom().inlet()).unwrap();
  b.connect(bidi_a.bottom().outlet(), snk_a2).unwrap();

  let src_b1 = b.add(GraphSourceProbe::<i32>::new("src_b1", events.clone()));
  let snk_b1 = b.add(GraphSinkProbe::<i32>::new("snk_b1", events.clone()));
  let src_b2 = b.add(GraphSourceProbe::<String>::new("src_b2", events.clone()));
  let snk_b2 = b.add(GraphSinkProbe::<String>::new("snk_b2", events.clone()));
  let (bidi_b, sw_b) = blueprint.add_to(&mut b).unwrap();
  b.connect(src_b1, bidi_b.top().inlet()).unwrap();
  b.connect(bidi_b.top().outlet(), snk_b1).unwrap();
  b.connect(src_b2, bidi_b.bottom().inlet()).unwrap();
  b.connect(bidi_b.bottom().outlet(), snk_b2).unwrap();

  let both = b.combine(sw_a, sw_b, |a, b| (a, b)).unwrap();
  let (mut interpreter, (switch_a, switch_b)) =
    b.build(both).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  interpreter.init();
  interpreter.execute(LIMIT);

  // Shutting down switch_a closes both directions of bidi_a while leaving bidi_b running.
  switch_a.shutdown();
  interpreter.run_async_inputs(usize::MAX, LIMIT);

  {
    let log = events.lock().unwrap();
    assert!(log.contains(&InterpreterTestEvent::OnComplete("snk_a1".into())));
    assert!(log.contains(&InterpreterTestEvent::OnComplete("snk_a2".into())));
    assert!(log.iter().any(|e| matches!(e, InterpreterTestEvent::Cancel(label, _) if label == "src_a1")));
    assert!(log.iter().any(|e| matches!(e, InterpreterTestEvent::Cancel(label, _) if label == "src_a2")));
    assert!(!log.contains(&InterpreterTestEvent::OnComplete("snk_b1".into())));
    assert!(!log.contains(&InterpreterTestEvent::OnComplete("snk_b2".into())));
  }

  // bidi_b still forwards elements on both channels and then fails both on abort.
  interpreter.with_stage_context(snk_b1.stage(), |cx| cx.pull(InletId::new(0)).unwrap());
  interpreter.execute(LIMIT);
  interpreter.with_stage_context(src_b1.stage(), |cx| cx.push(OutletId::new(0), 42_i32).unwrap());
  interpreter.execute(LIMIT);
  assert!(events.lock().unwrap().contains(&InterpreterTestEvent::OnNext("snk_b1".into(), "42".into())));

  switch_b.abort(te("BidiAbort"));
  interpreter.run_async_inputs(usize::MAX, LIMIT);
  {
    let log = events.lock().unwrap();
    assert!(log.iter().any(
      |e| matches!(e, InterpreterTestEvent::OnError(label, msg) if label == "snk_b1" && msg.contains("BidiAbort"))
    ));
    assert!(log.iter().any(
      |e| matches!(e, InterpreterTestEvent::OnError(label, msg) if label == "snk_b2" && msg.contains("BidiAbort"))
    ));
  }
}

#[test]
fn shared_kill_switch_flow_bidi_must_abort_both_directions_together_with_flow() {
  let switch = KillSwitches::shared("shared-bidi");
  let events: Arc<Mutex<Vec<InterpreterTestEvent>>> = Arc::new(Mutex::new(Vec::new()));

  let mut b = GraphDsl::new();
  let src1 = b.add(GraphSourceProbe::<i32>::new("src1", events.clone()));
  let snk1 = b.add(GraphSinkProbe::<i32>::new("snk1", events.clone()));
  let src2 = b.add(GraphSourceProbe::<String>::new("src2", events.clone()));
  let snk2 = b.add(GraphSinkProbe::<String>::new("snk2", events.clone()));
  let (bidi, mat_bidi) = b.add_mat(switch.flow_bidi::<i32, String>());
  b.connect(src1, bidi.top().inlet()).unwrap();
  b.connect(bidi.top().outlet(), snk1).unwrap();
  b.connect(src2, bidi.bottom().inlet()).unwrap();
  b.connect(bidi.bottom().outlet(), snk2).unwrap();

  let src3 = b.add(GraphSourceProbe::<i32>::new("src3", events.clone()));
  let snk3 = b.add(GraphSinkProbe::<i32>::new("snk3", events.clone()));
  let (flow, mat_flow) = b.add_mat::<TypedFlow<_>>(TypedFlow::new(switch.flow::<i32>()));
  b.connect(src3, flow.inlet()).unwrap();
  b.connect(flow.outlet(), snk3).unwrap();

  let both = b.combine(mat_bidi, mat_flow, |left, right| (left, right)).unwrap();
  let (mut interpreter, (sw1, sw2)) = b.build(both).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  interpreter.init();
  interpreter.execute(LIMIT);
  assert_eq!(sw1, switch);
  assert_eq!(sw2, switch);

  // Downstream cancelling channel 1 of the bidi only cancels src1, leaving channel 2 alive.
  interpreter.with_stage_context(snk1.stage(), |cx| cx.cancel(InletId::new(0), None));
  interpreter.execute(LIMIT);
  {
    let log = events.lock().unwrap();
    assert!(log.iter().any(|e| matches!(e, InterpreterTestEvent::Cancel(label, _) if label == "src1")));
    assert!(!log.iter().any(|e| matches!(e, InterpreterTestEvent::Cancel(label, _) if label == "src2")));
  }

  // Aborting the shared switch fails channel 2 and the flow simultaneously.
  switch.abort(te("SharedBidiAbort"));
  interpreter.run_async_inputs(usize::MAX, LIMIT);
  {
    let log = events.lock().unwrap();
    assert!(log.iter().any(
      |e| matches!(e, InterpreterTestEvent::OnError(label, msg) if label == "snk2" && msg.contains("SharedBidiAbort"))
    ));
    assert!(log.iter().any(
      |e| matches!(e, InterpreterTestEvent::OnError(label, msg) if label == "snk3" && msg.contains("SharedBidiAbort"))
    ));
  }
  assert_eq!(switch.termination_signal().listener_count(), 0);
}
