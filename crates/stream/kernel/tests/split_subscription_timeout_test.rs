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
    interpreter::{Connection, GraphInterpreter},
    materializer::StreamMaterializer,
    operators::SourceStage,
    shape::{InletId, OutletId},
    stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
    stage_actor::StreamSupervisor,
    substream::{source::SubSource, SplitStage},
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
