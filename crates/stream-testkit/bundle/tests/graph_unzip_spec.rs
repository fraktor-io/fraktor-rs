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

//! Port of `stream-tests/.../scaladsl/GraphUnzipSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use std::{sync::Arc, time::Duration};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Source},
  graph_ops::{
    zip_unzip::{Unzip, Zip},
    GraphDsl, GraphFlow,
  },
  operators::{BufferStage, MapStage, OverflowStrategy},
  shape::Outlet,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSubscriber};

use super::{
  junction_streams::{connect_probe, connect_publisher, connect_source, expect_cancellation, run_closed},
  stream_system::StreamSystem,
};

/// `pekko.stream.materializer.initial-input-buffer-size = 2` (`GraphUnzipSpec.scala:23-25`).
fn materializer() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

fn pairs() -> Source<(i32, &'static str)> {
  Source::from_vec(vec![(1, "a"), (2, "b"), (3, "c")])
}

fn via<T: Send + 'static>(b: &mut GraphDsl, outlet: Outlet<T>, flow: &Flow<T, T, NotUsed>) -> Outlet<T> {
  let (shape, mat) = flow.graph().add_to(b).expect("the flow joins the graph");
  b.discard(mat).expect("the flow belongs to the graph");
  b.connect(outlet, shape.inlet()).expect("the outlet is free");
  shape.outlet()
}

fn buffer<T: Send + 'static>() -> Flow<T, T, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(BufferStage::new(16, OverflowStrategy::Backpressure)))
}

type Probes = (Arc<TestSubscriber<i32>>, Arc<TestSubscriber<&'static str>>);

/// Runs `source ~> unzip` with one probe on each outlet.
fn run_unzip(mat: &StreamSystem, source: &Source<(i32, &'static str)>) -> Probes {
  let (c1, c2) = (TestSubscriber::manual_probe(), TestSubscriber::manual_probe());
  let mut b = GraphDsl::new();
  let unzip = b.add(Unzip::<i32, &'static str>::new());
  connect_source(&mut b, source, unzip.inlet());
  connect_probe(&mut b, unzip.out0(), &c1);
  connect_probe(&mut b, unzip.out1(), &c2);
  run_closed(b, mat);
  (c1, c2)
}

#[test]
fn unzip_to_two_subscribers() {
  let mat = materializer();
  let (c1, c2) = (TestSubscriber::manual_probe(), TestSubscriber::manual_probe());
  let mut b = GraphDsl::new();
  let unzip = b.add(Unzip::<i32, &'static str>::new());
  connect_source(&mut b, &pairs(), unzip.inlet());
  let right = via(&mut b, unzip.out1(), &buffer());
  connect_probe(&mut b, right, &c2);
  let left = via(&mut b, unzip.out0(), &buffer().via_stage(MapStage::new(|x: i32| x * 2)));
  connect_probe(&mut b, left, &c1);
  run_closed(b, &mat);

  let sub1 = c1.expect_subscription();
  let sub2 = c2.expect_subscription();
  sub1.request(1).expect("request");
  sub2.request(2).expect("request");
  c1.expect_next(2);
  assert!(c1.receive_within(Duration::from_millis(100)).is_empty());
  c2.expect_next("a");
  c2.expect_next("b");
  assert!(c2.receive_within(Duration::from_millis(100)).is_empty());
  sub1.request(3).expect("request");
  c1.expect_next(2 * 2);
  c1.expect_next(3 * 2);
  c1.expect_complete();
  sub2.request(3).expect("request");
  c2.expect_next("c");
  c2.expect_complete();
}

#[test]
fn produce_to_right_downstream_even_though_left_downstream_cancels() {
  let mat = materializer();
  let (c1, c2) = run_unzip(&mat, &pairs());
  let sub1 = c1.expect_subscription();
  let sub2 = c2.expect_subscription();
  sub1.cancel().expect("cancel");
  sub2.request(3).expect("request");
  c2.expect_next("a");
  c2.expect_next("b");
  c2.expect_next("c");
  c2.expect_complete();
}

#[test]
fn produce_to_left_downstream_even_though_right_downstream_cancels() {
  let mat = materializer();
  let (c1, c2) = run_unzip(&mat, &pairs());
  let sub1 = c1.expect_subscription();
  let sub2 = c2.expect_subscription();
  sub2.cancel().expect("cancel");
  sub1.request(3).expect("request");
  c1.expect_next(1);
  c1.expect_next(2);
  c1.expect_next(3);
  c1.expect_complete();
}

#[test]
fn not_push_twice_when_pull_is_followed_by_cancel_before_element_has_been_pushed() {
  let mat = materializer();
  let (c1, c2) = run_unzip(&mat, &pairs());
  let sub1 = c1.expect_subscription();
  let sub2 = c2.expect_subscription();
  sub2.request(3).expect("request");
  sub1.request(3).expect("request");
  sub2.cancel().expect("cancel");
  c1.expect_next(1);
  c1.expect_next(2);
  c1.expect_next(3);
  c1.expect_complete();
}

#[test]
fn not_lose_elements_when_pull_is_followed_by_cancel_before_other_sink_has_requested() {
  let mat = materializer();
  let (c1, c2) = run_unzip(&mat, &pairs());
  let sub1 = c1.expect_subscription();
  let sub2 = c2.expect_subscription();
  sub2.request(3).expect("request");
  sub2.cancel().expect("cancel");
  sub1.request(3).expect("request");
  c1.expect_next(1);
  c1.expect_next(2);
  c1.expect_next(3);
  c1.expect_complete();
}

#[test]
fn cancel_upstream_when_downstreams_cancel() {
  let mat = materializer();
  let p1 = TestPublisher::manual_probe();
  let (c1, c2) = (TestSubscriber::manual_probe(), TestSubscriber::manual_probe());
  let mut b = GraphDsl::new();
  let unzip = b.add(Unzip::<i32, &'static str>::new());
  connect_publisher(&mut b, p1.clone(), unzip.inlet());
  connect_probe(&mut b, unzip.out0(), &c1);
  connect_probe(&mut b, unzip.out1(), &c2);
  run_closed(b, &mat);

  p1.expect_subscription();
  let sub1 = c1.expect_subscription();
  let sub2 = c2.expect_subscription();
  sub1.request(3).expect("request");
  sub2.request(3).expect("request");
  assert_eq!(p1.expect_request(), 16);
  p1.send_next((1, "a"));
  c1.expect_next(1);
  c2.expect_next("a");
  p1.send_next((2, "b"));
  c1.expect_next(2);
  c2.expect_next("b");
  sub1.cancel().expect("cancel");
  sub2.cancel().expect("cancel");
  expect_cancellation(&p1);
}

#[test]
fn work_with_zip() {
  let mat = materializer();
  let c1 = TestSubscriber::manual_probe();
  let mut b = GraphDsl::new();
  let zip = b.add(Zip::<i32, &'static str>::new());
  let unzip = b.add(Unzip::<i32, &'static str>::new());
  connect_source(&mut b, &pairs(), unzip.inlet());
  b.connect(unzip.out0(), zip.in0()).expect("the left ports are free");
  b.connect(unzip.out1(), zip.in1()).expect("the right ports are free");
  connect_probe(&mut b, zip.out(), &c1);
  run_closed(b, &mat);

  let sub1 = c1.expect_subscription();
  sub1.request(5).expect("request");
  c1.expect_next((1, "a"));
  c1.expect_next((2, "b"));
  c1.expect_next((3, "c"));
  c1.expect_complete();
}
