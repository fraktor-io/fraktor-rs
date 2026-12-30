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

//! Port of `stream-tests/.../scaladsl/FlowWatchTerminationSpec.scala`.
//!
//! `TestSource` is a source of a `TestPublisher::probe`. The original pipes the future of "complete future for graph"
//! to `testActor`; the test looks at the future itself for the same time.

extern crate fraktor_actor;

use std::{error::Error, fmt, sync::Arc, thread::sleep, time::Duration};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::{AbruptTerminationError, StreamError},
  flow_control::monitor::{WatchTerminationFlow, WatchTerminationFuture},
  graph_ops::GraphFlow,
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSink, TestSubscriber};

use super::{
  stage_blueprint::{await_some, concat},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

#[derive(Debug)]
struct RuntimeError;

impl fmt::Display for RuntimeError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Stream failed.")
  }
}

impl Error for RuntimeError {}

fn watch_termination() -> Flow<i32, i32, WatchTerminationFuture> {
  Flow::from_graph(GraphFlow::from_flow_stage(WatchTerminationFlow::new()))
}

/// The end of `future`, for which `futureValue` waits.
fn outcome(future: &WatchTerminationFuture) -> Result<(), StreamError> {
  await_some("the watched termination", || future.value())
}

/// `Source(elements).watchTermination(Keep.right).toMat(TestSink[Int]())(Keep.both).run()`.
fn run_watched(mat: &StreamSystem, elements: Vec<i32>) -> (WatchTerminationFuture, Arc<TestSubscriber<i32>>) {
  Source::from_vec(elements)
    .via_mat(watch_termination(), Keep::right)
    .to_mat(TestSink::probe(), Keep::both)
    .run(mat)
    .expect("the stream runs")
}

/// `FlowWatchTerminationSpec.scala:31-36`.
#[test]
fn complete_future_when_stream_is_completed() {
  let mat = StreamSystem::start();
  let (future, p) = run_watched(&mat, vec![1, 2, 3, 4]);
  p.request(4).expect_next_n_elements(1..=4);
  outcome(&future).expect("the stream completes");
  p.expect_complete();
}

/// `FlowWatchTerminationSpec.scala:38-42`.
#[test]
fn complete_future_when_stream_is_cancelled_from_downstream() {
  let mat = StreamSystem::start();
  let (future, p) = run_watched(&mat, vec![1, 2, 3, 4]);
  p.request(3).expect_next_n_elements(1..=3).cancel();
  outcome(&future).expect("the cancellation completes the future");
}

/// `FlowWatchTerminationSpec.scala:44-50`.
#[test]
fn fail_future_when_stream_is_failed() {
  let mat = StreamSystem::start();
  let ex = StreamError::from_error(RuntimeError);
  let p = TestPublisher::<i32>::probe();
  let future = Source::from_publisher(p.clone())
    .via_mat(watch_termination(), Keep::right)
    .to(Sink::ignore())
    .run(&mat)
    .expect("the stream runs");
  p.send_next(1);
  p.send_error(ex.clone());
  let error = outcome(&future).expect_err("the stream fails");
  assert!(error.same_instance(&ex), "unexpected error: {error}");
}

/// `FlowWatchTerminationSpec.scala:52-56`.
#[test]
fn complete_the_future_for_an_empty_stream() {
  let mat = StreamSystem::start();
  let (future, p) = run_watched(&mat, Vec::new());
  p.request(1);
  outcome(&future).expect("the stream completes");
}

/// `FlowWatchTerminationSpec.scala:58-76`.
#[test]
fn complete_future_for_graph() {
  let mat = StreamSystem::start();
  let source_probe = TestPublisher::<i32>::probe();
  let (future, sink_probe) = Source::from_publisher(source_probe.clone())
    .via_mat(watch_termination(), Keep::right)
    .via(concat(Source::from_vec(vec![2, 3, 4, 5])))
    .to_mat(TestSink::probe(), Keep::both)
    .run(&mat)
    .expect("the stream runs");
  sink_probe.request(5);
  source_probe.send_next(1);
  sink_probe.expect_next(1);
  sleep(dilated(Duration::from_millis(300)));
  assert!(future.value().is_none(), "the future completed before its upstream");

  source_probe.send_complete();
  outcome(&future).expect("the watched part completes");

  sink_probe.expect_next_n_elements(2..=5).expect_complete();
}

/// `FlowWatchTerminationSpec.scala:78-85`.
#[test]
fn fail_future_when_stream_abruptly_terminated() {
  let mat = StreamSystem::start();
  let future = Source::from_publisher(TestPublisher::<i32>::probe())
    .via_mat(watch_termination(), Keep::right)
    .to(Sink::ignore())
    .run(&mat)
    .expect("the stream runs");
  mat.shutdown();

  let error = outcome(&future).expect_err("the stream fails");
  assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "unexpected error: {error:?}");
}
