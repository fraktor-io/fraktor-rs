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
  graph_ops::{FlowShape, GraphDsl, GraphStage, Inlet, Merge, Outlet},
  operators::{FlowStage, OnCompleteSink, RecoverStage},
  shape::InletId,
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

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

fn manual<T: fmt::Debug + PartialEq + Send + 'static>(operators: Vec<Box<dyn FlowStage>>) -> LinearStreamProbe<T, T> {
  LinearStreamProbe::manual(operators, &Attributes::none())
}

fn single() -> (Box<dyn FlowStage>, UniqueKillSwitch) {
  let (flow, switch) = KillSwitches::single::<i32>();
  (Box::new(flow), switch)
}

fn shared_flow<T: Send + 'static>(switch: &SharedKillSwitch) -> Box<dyn FlowStage> {
  Box::new(switch.flow::<T>())
}

/// `Sink.ignore` with its materialized `Future[Done]` observed as an outcome slot.
type Outcome = Arc<Mutex<Option<Result<(), String>>>>;

// --- A UniqueKillSwitch must ---

#[test]
fn unique_kill_switch_must_stop_a_stream_if_requested() {
  let (flow, switch) = single();
  let mut probe = manual::<i32>(vec![flow]);
  probe.request(1).send_next(1).expect_next(1);

  switch.shutdown();
  probe.expect_cancellation();
  probe.expect_complete();
}

#[test]
fn unique_kill_switch_must_fail_a_stream_if_requested() {
  let (flow, switch) = single();
  let mut probe = manual::<i32>(vec![flow]);
  probe.request(1).send_next(1).expect_next(1);

  switch.abort(te("Abort"));
  probe.expect_cancellation();
  assert_te(&probe.expect_error(), "Abort");
}

#[test]
fn unique_kill_switch_must_work_if_used_multiple_times_in_a_flow() {
  let (flow1, switch1) = single();
  let (flow2, switch2) = single();
  let recover: Box<dyn FlowStage> = Box::new(RecoverStage::<i32>::new(|error| error.downcast_ref::<Te>().map(|_| -1)));
  let mut probe = manual::<i32>(vec![flow1, recover, flow2]);
  probe.request(1).send_next(1).expect_next(1);

  switch1.abort(te("Abort"));
  probe.expect_cancellation();
  probe.request_next(-1);

  switch2.shutdown();
  probe.expect_complete();
}

#[test]
fn unique_kill_switch_must_ignore_completion_after_already_completed() {
  let (flow, switch) = single();
  let mut probe = manual::<i32>(vec![flow]);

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
fn a_cloned_shared_kill_switch_stops_its_flow() {
  let switch = KillSwitches::shared("switch");
  let outcome: Outcome = Arc::new(Mutex::new(None));
  let slot = outcome.clone();
  let sink = OnCompleteSink::<i32>::new(move |result| {
    *slot.lock().unwrap() = Some(result.map_err(|error| error.to_string()));
  });
  let flow = switch.flow::<i32>();
  let shutdown_switch = switch.clone();
  let mut probe =
    LinearStreamProbe::<i32, i32>::manual_to_sink(vec![Box::new(flow)], Box::new(sink), &Attributes::none());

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

  fn create_logic(self, in_connections: Vec<usize>, out_connections: Vec<usize>) -> StageLogic {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_out_handler(0, Box::new(SilentOut));
    logic
  }
}

/// A flow stage added to a `GraphDsl`.
struct Via(Box<dyn FlowStage>);

impl GraphStage for Via {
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

  fn create_logic(self, in_connections: Vec<usize>, out_connections: Vec<usize>) -> StageLogic {
    self.0.create_logic(in_connections[0], out_connections[0], &Attributes::none())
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

  fn create_logic(self, in_connections: Vec<usize>, out_connections: Vec<usize>) -> StageLogic {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_in_handler(0, Box::new(CompletionIn(self.0)));
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    logic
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
  let mut interpreter = b.build().unwrap();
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

#[test]
#[ignore = "pending in Pekko v2.0.0 (toString of the flow), tracked by #1896"]
fn shared_kill_switch_must_use_its_name_on_the_flows_it_hands_out() {
  let switch = KillSwitches::shared("mySwitchName");
  assert_eq!(switch.to_string(), "KillSwitch(mySwitchName)");
}
