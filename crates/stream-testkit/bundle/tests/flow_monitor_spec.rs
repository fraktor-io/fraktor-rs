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

//! Port of `stream-tests/.../scaladsl/FlowMonitorSpec.scala`.
//!
//! The original passes `monitor.state == expected` to `awaitAssert`, which only waits for a block that does not
//! throw (`TestKit.scala:329-358`), so a wrong state passes there. [`await_state`] waits for the state itself.

extern crate fraktor_actor;

use std::{fmt::Debug, sync::Arc};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::StreamError,
  flow_control::monitor::{FlowMonitor, FlowMonitorState, MonitorFlow},
  graph_ops::GraphFlow,
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSink, TestSubscriber};

use super::{stage_blueprint::await_some, stream_system::StreamSystem};

/// `TestSource[Any]().monitor`.
fn monitored<T: Clone + Send + 'static>(source: Arc<TestPublisher<T>>) -> Source<T, FlowMonitor<T>> {
  let monitor = Flow::from_graph(GraphFlow::from_flow_stage(MonitorFlow::new()));
  Source::from_publisher(source).via_mat(monitor, Keep::right)
}

/// `TestSource[Any]().monitorMat(Keep.both).toMat(TestSink[Any]())(Keep.both).run()`.
fn run<T: Clone + Send + 'static>(
  mat: &StreamSystem,
) -> (Arc<TestPublisher<T>>, FlowMonitor<T>, Arc<TestSubscriber<T>>) {
  let source = TestPublisher::probe();
  let (monitor, sink) =
    monitored(source.clone()).to_mat(TestSink::probe(), Keep::both).run(mat).expect("the stream runs");
  (source, monitor, sink)
}

/// `awaitAssert(monitor.state == expected, 3.seconds)`.
fn await_state<T: Clone + Debug>(monitor: &FlowMonitor<T>, expected: impl Fn(&FlowMonitorState<T>) -> bool) {
  await_some("the state of the monitor", || expected(&monitor.state()).then_some(()));
}

/// `FlowMonitorSpec.scala:29-35`.
#[test]
fn return_finished_when_stream_is_completed() {
  let mat = StreamSystem::start();
  let (source, monitor, sink) = run::<&str>(&mat);
  source.expect_subscription();
  source.send_complete();
  await_state(&monitor, |state| matches!(state, FlowMonitorState::Finished));
  sink.expect_subscription().request(1).expect("request");
  sink.expect_complete();
}

/// `FlowMonitorSpec.scala:37-42`.
#[test]
fn return_finished_when_stream_is_cancelled_from_downstream() {
  let mat = StreamSystem::start();
  let (_source, monitor, sink) = run::<&str>(&mat);
  sink.cancel();
  await_state(&monitor, |state| matches!(state, FlowMonitorState::Finished));
}

/// `FlowMonitorSpec.scala:44-51`.
#[test]
fn return_failed_when_stream_fails_and_propagate_the_error() {
  let mat = StreamSystem::start();
  let (source, monitor, sink) = run::<&str>(&mat);
  let ex = StreamError::from_message("Source failed");
  source.expect_subscription();
  source.send_error(ex.clone());
  await_state(&monitor, |state| matches!(state, FlowMonitorState::Failed(error) if error.same_instance(&ex)));
  sink.expect_subscription().request(1).expect("request");
  let error = sink.expect_error();
  assert!(error.same_instance(&ex), "unexpected error: {error}");
}

/// `FlowMonitorSpec.scala:53-59`.
#[test]
fn return_initialized_for_an_empty_stream() {
  let mat = StreamSystem::start();
  let (source, monitor, sink) = run::<&str>(&mat);
  await_state(&monitor, |state| matches!(state, FlowMonitorState::Initialized));
  source.expect_request();
  sink.expect_subscription();
}

/// `FlowMonitorSpec.scala:61-68`.
#[test]
fn return_received_after_receiving_a_message() {
  let mat = StreamSystem::start();
  let (source, monitor, sink) = run(&mat);
  source.send_next("message");
  sink.request(1).expect_next("message");
  await_state(&monitor, |state| matches!(state, FlowMonitorState::Received("message")));
}

/// `FlowMonitorSpec.scala:72-79`: the element is a state itself.
#[test]
fn return_received_after_receiving_a_stream_state_message() {
  let mat = StreamSystem::start();
  let (source, monitor, sink) = run(&mat);
  source.send_next(FlowMonitorState::Received("message"));
  sink.request(1).expect_next_pf(|state| matches!(state, FlowMonitorState::Received("message")).then_some(()));
  await_state(&monitor, |state| matches!(state, FlowMonitorState::Received(FlowMonitorState::Received("message"))));
}

/// `FlowMonitorSpec.scala:81-88`.
#[test]
fn return_failed_when_stream_is_abruptly_terminated() {
  let mat = StreamSystem::start();
  let monitor = monitored(TestPublisher::<&str>::probe()).to(Sink::ignore()).run(&mat).expect("the stream runs");
  mat.shutdown();
  await_state(&monitor, |state| matches!(state, FlowMonitorState::Failed(_)));
}
