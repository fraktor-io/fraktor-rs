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

//! Subscription timeout tests for `splitWhen` and `splitAfter`
//! (`StreamOfStreams.scala:677-683,706-707,933-937`,
//! `FlowSplitWhenSpec.scala:316-325`, `FlowSplitAfterSpec.scala:301-310`, #2576).

extern crate fraktor_actor;

mod support {
  mod test_time;

  pub(super) use test_time::TestTime;
}

use std::{
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::{
  async_time::StageTimerRegistry,
  kernel::{
    attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
    error::{StreamError, SubscriptionTimeoutError},
    graph_ops::{GraphDsl, GraphStage, TypedFlow},
    interpreter::{Connection, GraphInterpreter},
    materializer::StreamMaterializer,
    operators::SourceStage,
    shape::{Inlet, InletId, Outlet, OutletId},
    stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
    stage_actor::StreamSupervisor,
    substream::{source::SubSource, SplitStage},
    traversal::NotUsed,
  },
};
use support::TestTime;

const IN: InletId = InletId::new(0);
const TIMEOUT: Duration = Duration::from_millis(80);
const WAIT: Duration = Duration::from_secs(5);

/// Emits one element and stays open (like `Source.single(1).concat(Source.maybe)`).
struct OneThenNever(bool);

impl OutHandler for OneThenNever {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.0 {
      self.0 = true;
      cx.push(OutletId::new(0), 1).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

#[derive(Default)]
struct Capture {
  substream: Option<SubSource<i32>>,
}

struct GrabSubstream(Arc<Mutex<Capture>>);

impl InHandler for GrabSubstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let source = cx.grab::<SubSource<i32>>(IN)?;
    self.0.lock().expect("capture").substream = Some(source);
    Ok(())
  }
}

#[derive(Default)]
struct SubSignals {
  values: Vec<i32>,
  error: Option<StreamError>,
}

struct SubSinkProbe(Arc<Mutex<SubSignals>>);

impl InHandler for SubSinkProbe {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(IN)?;
    self.0.lock().expect("signals").values.push(v);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("signals").error = Some(error);
    Ok(())
  }
}

fn start_pooled(name: &str) -> ActorSystem {
  let boundary = Arc::new(ChannelBoundary::new());
  let executors = [
    (DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().expect("default")),
    (INTERNAL_DISPATCHER_ID, boundary.internal_dispatcher_executor_factory().expect("internal")),
  ];
  let dispatchers = executors
    .into_iter()
    .fold(Dispatchers::with_defaults(), |all, (id, factory)| all.with_executor(id, factory, Throughput::new(5)));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(name, boundary, setup)
}

fn run_timeout_case(name: &str, stage: SplitStage<i32>) {
  let timeout = TestTime::dilated(TIMEOUT);
  let mut system = start_pooled(name);
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let registry = StageTimerRegistry::new(supervisor.clock().expect("clock"));
  let attributes = Attributes::from_attribute(SubscriptionTimeoutAttribute::new(
    SubscriptionTimeoutMode::Cancel,
    u64::try_from(timeout.as_millis()).expect("millis"),
  ));
  let split_logic = stage.build_stage_logic(1, 0, 1, &registry, &attributes).expect("split logic");
  let capture: Arc<Mutex<Capture>> = Arc::default();
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(OneThenNever(false)));
  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_in_handler(0, Box::new(GrabSubstream(capture.clone())));
  sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
  let interpreter = GraphInterpreter::new(vec![source, split_logic, sink], connections);
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  materializer.materialize_interpreter(interpreter, Some(registry)).expect("hosted");

  let deadline = Instant::now() + TestTime::dilated(WAIT);
  while capture.lock().expect("capture").substream.is_none() && Instant::now() < deadline {
    system.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(2)));
  }
  let sub = capture.lock().expect("capture").substream.take().expect("substream emitted");

  // Wait past the subscription timeout without materializing `sub`.
  let wait_until = Instant::now() + timeout + TestTime::dilated(Duration::from_millis(80));
  while Instant::now() < wait_until {
    system.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(5)));
  }

  // Later materialization of `sub` must fail with `SubscriptionTimeoutError`.
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let (sub_src, _) = sub.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).expect("sub src");
  let sub_signals: Arc<Mutex<SubSignals>> = Arc::default();
  let mut sub_sink = StageLogic::new(vec![0], vec![]);
  sub_sink.set_in_handler(0, Box::new(SubSinkProbe(sub_signals.clone())));
  sub_sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  let mut sub_graph = GraphInterpreter::new(vec![sub_src, sub_sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  sub_graph.init();
  sub_graph.execute(100);

  let err = sub_signals.lock().expect("signals").error.clone().expect("expected SubscriptionTimeoutError");
  assert!(err.downcast_ref::<SubscriptionTimeoutError>().is_some(), "expected SubscriptionTimeoutError, got {err}");
  materializer.shutdown();
}

/// Port of `FlowSplitWhenSpec`: "fail stream if substream not materialized in time"
/// (`FlowSplitWhenSpec.scala:316-325`).
#[test]
fn split_when_fails_substream_if_not_materialized_in_time() {
  run_timeout_case("SplitWhenTimeout", SplitStage::when(|_: &i32| Ok(true)));
}

/// Port of `FlowSplitAfterSpec`: "fail stream if substream not materialized in time"
/// (`FlowSplitAfterSpec.scala:301-310`).
#[test]
fn split_after_fails_substream_if_not_materialized_in_time() {
  run_timeout_case("SplitAfterTimeout", SplitStage::after(|_: &i32| Ok(true)));
}

/// Pulling a split substream in time cancels its timer and delivers its element without error.
#[test]
fn split_substream_pulled_in_time_ignores_timeout() {
  for (name, stage) in [
    ("SplitWhenPulledInTime", SplitStage::when(|_: &i32| Ok(false))),
    ("SplitAfterPulledInTime", SplitStage::after(|_: &i32| Ok(false))),
  ] {
    let timeout = TestTime::dilated(TIMEOUT);
    let mut system = start_pooled(name);
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let registry = StageTimerRegistry::new(supervisor.clock().expect("clock"));
    let attributes = Attributes::from_attribute(SubscriptionTimeoutAttribute::new(
      SubscriptionTimeoutMode::Cancel,
      u64::try_from(timeout.as_millis()).expect("millis"),
    ));
    let split_logic = stage.build_stage_logic(1, 0, 1, &registry, &attributes).expect("split logic");
    let capture: Arc<Mutex<Capture>> = Arc::default();
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(OneThenNever(false)));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(GrabSubstream(capture.clone())));
    sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
    let interpreter = GraphInterpreter::new(vec![source, split_logic, sink], connections);
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    materializer.materialize_interpreter(interpreter, Some(registry)).expect("hosted");

    let deadline = Instant::now() + TestTime::dilated(WAIT);
    while capture.lock().expect("capture").substream.is_none() && Instant::now() < deadline {
      system.run_until_idle();
      thread::sleep(TestTime::dilated(Duration::from_millis(2)));
    }
    let sub = capture.lock().expect("capture").substream.take().expect("substream emitted");

    // Materialize and pull immediately (well before timeout).
    let env = MaterializationEnv::empty();
    let attrs = Attributes::none();
    let (sub_src, _) = sub.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).expect("sub src");
    let sub_signals: Arc<Mutex<SubSignals>> = Arc::default();
    let mut sub_sink = StageLogic::new(vec![0], vec![]);
    sub_sink.set_in_handler(0, Box::new(SubSinkProbe(sub_signals.clone())));
    sub_sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    let mut sub_graph =
      GraphInterpreter::new(vec![sub_src, sub_sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    sub_graph.init();
    sub_graph.execute(100);

    // Wait past the timeout and pump the substream interpreter.
    let wait_until = Instant::now() + timeout + TestTime::dilated(Duration::from_millis(60));
    while Instant::now() < wait_until {
      system.run_until_idle();
      let _ = sub_graph.run_async_inputs(16, 100);
      sub_graph.execute(100);
      thread::sleep(TestTime::dilated(Duration::from_millis(5)));
    }

    let signals = sub_signals.lock().expect("signals");
    assert_eq!(signals.values, vec![1], "{name}: element must arrive");
    assert!(signals.error.is_none(), "{name}: timer must not fail a pulled substream: {:?}", signals.error);
    drop(signals);
    materializer.shutdown();
  }
}

struct TwoItemsSource;

impl GraphStage for TwoItemsSource {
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
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    struct EmitTwo(u8);
    impl OutHandler for EmitTwo {
      fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
        self.0 += 1;
        match self.0 {
          | 1 => cx.push(OutletId::new(0), 1).map_err(StreamError::from_protocol),
          | 2 => {
            cx.push(OutletId::new(0), 2).map_err(StreamError::from_protocol)?;
            cx.complete_stage();
            Ok(())
          },
          | _ => {
            cx.complete_stage();
            Ok(())
          },
        }
      }
    }
    let mut logic = StageLogic::new(vec![], out_connections);
    logic.set_label("two-items");
    logic.set_out_handler(0, Box::new(EmitTwo(0)));
    Ok((logic, NotUsed))
  }
}

#[derive(Default)]
struct OuterSinkState {
  substreams: Vec<SubSource<i32>>,
  completed: bool,
}

struct CollectSubstreamsSink(Arc<Mutex<OuterSinkState>>);

impl GraphStage for CollectSubstreamsSink {
  type Mat = NotUsed;
  type Shape = Inlet<SubSource<i32>>;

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
    struct In(Arc<Mutex<OuterSinkState>>);
    impl InHandler for In {
      fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
        let sub = cx.grab::<SubSource<i32>>(IN)?;
        self.0.lock().expect("state").substreams.push(sub);
        cx.pull(IN).map_err(StreamError::from_protocol)
      }

      fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
        self.0.lock().expect("state").completed = true;
        cx.complete_stage();
        Ok(())
      }
    }
    let mut logic = StageLogic::new(in_connections, vec![]);
    logic.set_label("collect-substreams");
    logic.set_in_handler(0, Box::new(In(self.0.clone())));
    logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    Ok((logic, NotUsed))
  }
}

/// Real `FlowStage` materialization via `StreamMaterializer::materialize_graph` wires subscription
/// timers into `SplitStage`, and timing out an unused substream unblocks the parent stage so the
/// next substream is emitted and the outer stream completes cleanly.
#[test]
fn split_stage_flow_stage_materialization_times_out_and_unblocks_parent() {
  let timeout = TestTime::dilated(TIMEOUT);
  let mut system = start_pooled("SplitFlowStageTimeout");
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let state: Arc<Mutex<OuterSinkState>> = Arc::default();
  let attributes = Attributes::from_attribute(SubscriptionTimeoutAttribute::new(
    SubscriptionTimeoutMode::Cancel,
    u64::try_from(timeout.as_millis()).expect("millis"),
  ));
  let mut dsl = GraphDsl::new();
  let src = dsl.add(TwoItemsSource);
  let split = dsl.add_with_attributes(TypedFlow::new(SplitStage::<i32>::when(|_| Ok(true))), attributes);
  let sink = dsl.add(CollectSubstreamsSink(state.clone()));
  dsl.connect(src, split.inlet()).expect("wire src->split");
  dsl.connect(split.outlet(), sink).expect("wire split->sink");
  let graph = dsl.build_closed().expect("graph");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let _ = materializer.materialize_graph(&graph).expect("materialize");

  // Wait for the first substream to arrive without materializing it, then let it time out so the
  // parent is unblocked and emits the second substream.
  let deadline = Instant::now() + TestTime::dilated(WAIT);
  while state.lock().expect("state").substreams.len() < 2 && Instant::now() < deadline {
    system.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(5)));
  }
  let (sub1, sub2) = {
    let mut guard = state.lock().expect("state");
    assert_eq!(guard.substreams.len(), 2, "parent must unblock after first substream times out");
    let second = guard.substreams.pop().expect("second substream");
    let first = guard.substreams.pop().expect("first substream");
    (first, second)
  };

  // First substream timed out: materializing it later fails with SubscriptionTimeoutError.
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let (sub1_src, _) = sub1.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).expect("sub1");
  let sub1_signals: Arc<Mutex<SubSignals>> = Arc::default();
  let mut sub1_sink = StageLogic::new(vec![0], vec![]);
  sub1_sink.set_in_handler(0, Box::new(SubSinkProbe(sub1_signals.clone())));
  sub1_sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  let mut sub1_graph =
    GraphInterpreter::new(vec![sub1_src, sub1_sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  sub1_graph.init();
  sub1_graph.execute(100);
  let err = sub1_signals.lock().expect("sub1 signals").error.clone().expect("sub1 must fail with timeout");
  assert!(err.downcast_ref::<SubscriptionTimeoutError>().is_some(), "expected SubscriptionTimeoutError, got {err}");

  // Second substream is still live: materializing it delivers element 2 and lets the parent finish.
  let (sub2_src, _) = sub2.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).expect("sub2");
  let sub2_signals: Arc<Mutex<SubSignals>> = Arc::default();
  let mut sub2_sink = StageLogic::new(vec![0], vec![]);
  sub2_sink.set_in_handler(0, Box::new(SubSinkProbe(sub2_signals.clone())));
  sub2_sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  let mut sub2_graph =
    GraphInterpreter::new(vec![sub2_src, sub2_sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  sub2_graph.init();
  sub2_graph.execute(100);

  let deadline = Instant::now() + TestTime::dilated(WAIT);
  while (!state.lock().expect("state").completed || sub2_signals.lock().expect("sub2").values.is_empty())
    && Instant::now() < deadline
  {
    system.run_until_idle();
    let _ = sub2_graph.run_async_inputs(16, 100);
    sub2_graph.execute(100);
    thread::sleep(TestTime::dilated(Duration::from_millis(5)));
  }

  assert_eq!(sub2_signals.lock().expect("sub2").values, vec![2], "second substream must deliver element 2");
  assert!(state.lock().expect("state").completed, "outer SplitStage must complete after second substream drains");
  materializer.shutdown();
}

/// Pooled-system split-timeout check that never calls `system.run_until_idle()`, proving the real
/// actor dispatcher threads fire the subscription timer on their own.
#[test]
fn split_timeout_fires_on_pooled_dispatcher_without_manual_pump() {
  let timeout = TestTime::dilated(TIMEOUT);
  let system = start_pooled("SplitTimeoutNoManualPump");
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let state: Arc<Mutex<OuterSinkState>> = Arc::default();
  let attributes = Attributes::from_attribute(SubscriptionTimeoutAttribute::new(
    SubscriptionTimeoutMode::Cancel,
    u64::try_from(timeout.as_millis()).expect("millis"),
  ));
  let mut dsl = GraphDsl::new();
  let src = dsl.add(TwoItemsSource);
  let split = dsl.add_with_attributes(TypedFlow::new(SplitStage::<i32>::when(|_| Ok(true))), attributes);
  let sink = dsl.add(CollectSubstreamsSink(state.clone()));
  dsl.connect(src, split.inlet()).expect("wire src->split");
  dsl.connect(split.outlet(), sink).expect("wire split->sink");
  let graph = dsl.build_closed().expect("graph");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let _ = materializer.materialize_graph(&graph).expect("materialize");

  // Wait purely on pooled dispatcher threads — no `system.run_until_idle()` or manual execute.
  let deadline = Instant::now() + TestTime::dilated(WAIT);
  while state.lock().expect("state").substreams.len() < 2 && Instant::now() < deadline {
    thread::sleep(TestTime::dilated(Duration::from_millis(5)));
  }
  let sub1 = {
    let mut guard = state.lock().expect("state");
    assert_eq!(guard.substreams.len(), 2, "pooled dispatcher must fire split timeout without manual pump");
    guard.substreams.remove(0)
  };

  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let (sub1_src, _) = sub1.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).expect("sub1");
  let sub1_signals: Arc<Mutex<SubSignals>> = Arc::default();
  let mut sub1_sink = StageLogic::new(vec![0], vec![]);
  sub1_sink.set_in_handler(0, Box::new(SubSinkProbe(sub1_signals.clone())));
  sub1_sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  let mut sub1_graph =
    GraphInterpreter::new(vec![sub1_src, sub1_sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  sub1_graph.init();
  sub1_graph.execute(100);
  let err = sub1_signals.lock().expect("sub1 signals").error.clone().expect("sub1 must fail with timeout");
  assert!(err.downcast_ref::<SubscriptionTimeoutError>().is_some(), "expected SubscriptionTimeoutError, got {err}");
  materializer.shutdown();
  drop(system);
}
