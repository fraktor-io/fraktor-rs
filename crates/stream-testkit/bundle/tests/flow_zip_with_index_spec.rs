// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowZipWithIndexSpec.scala` (Pekko v2.0.0).
//!
//! `ZipWith(math.max _)` is a `Zip` followed by a map, because fraktor has no `ZipWith` junction yet.

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, RunnableGraph, Sink, Source},
  graph_ops::{zip_unzip::Zip, GraphDsl, GraphFragment},
  operators::sink::ForeachSink,
  shape::{Inlet, Outlet, Shape, UniformFanInShape},
};
use fraktor_stream_testkit::testkit::TestSubscriber;

use super::{from_materialization_spec::sink_of, stage_blueprint::await_some, stream_system::StreamSystem};

/// The buffer sizes of `FlowZipWithIndexSpec.scala:26-29`.
fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// Adds `graph` and drops its materialized value (`Builder.add`).
fn add<S: Shape, M: Send + 'static>(b: &mut GraphDsl, graph: &GraphFragment<S, M>) -> S {
  let (shape, mat) = graph.add_to(b).expect("the graph joins the builder");
  b.discard(mat).expect("the value belongs to the builder");
  shape
}

/// `b.add(ZipWith[Int, Int, Int](math.max _))`.
fn add_zip_with_max(b: &mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<i32>) {
  let zip = b.add(Zip::<i32, i32>::new());
  let max = add(b, Flow::from_function(|(left, right): (i32, i32)| left.max(right)).graph());
  b.connect(zip.out(), max.inlet()).expect("both ports are free");
  (zip.in0(), zip.in1(), max.outlet())
}

/// A ZipWithIndex for Flow must: work in the happy case (`FlowZipWithIndexSpec.scala:42-57`).
#[test]
fn work_in_the_happy_case() {
  let mat = stream_system();
  let probe = TestSubscriber::manual_probe();
  Source::from_vec((7..=10).collect())
    .zip_with_index()
    .run_with(&Sink::from_subscriber(probe.clone()), &mat)
    .expect("the stream runs");
  let subscription = probe.expect_subscription();

  subscription.request(2).expect("request");
  probe.expect_next((7, 0));
  probe.expect_next((8, 1));

  subscription.request(1).expect("request");
  probe.expect_next((9, 2));
  subscription.request(1).expect("request");
  probe.expect_next((10, 3));

  probe.expect_complete();
}

/// A ZipWithIndex for Flow must: work in fruit example (`FlowZipWithIndexSpec.scala:59-64`).
///
/// The original prints the pairs. This port records the same lines and checks them.
#[test]
fn work_in_fruit_example() {
  let mat = stream_system();
  let lines = Arc::new(Mutex::new(Vec::new()));
  let printed = lines.clone();
  let foreach = sink_of(ForeachSink::new(move |pair: (&str, i64)| {
    printed.lock().expect("the lines").push(format!("{pair:?}"));
  }));
  let done = Source::from_vec(vec!["apple", "orange", "banana"])
    .zip_with_index()
    .run_with(&foreach, &mat)
    .expect("the stream runs");

  await_some("the end of the stream", || done.value()).expect("the stream succeeds");
  assert_eq!(*lines.lock().expect("the lines"), [r#"("apple", 0)"#, r#"("orange", 1)"#, r#"("banana", 2)"#]);
}

/// A ZipWithIndex for Flow must: support junction output ports (`FlowZipWithIndexSpec.scala:66-98`).
#[test]
fn support_junction_output_ports() {
  let mat = stream_system();
  let pick_max_of_three = GraphFragment::new(|b| {
    let (first, second, zip1) = add_zip_with_max(b);
    let (zip2_in0, third, out) = add_zip_with_max(b);
    b.from(zip1).to(zip2_in0)?;
    Ok((UniformFanInShape::new(vec![first, second, third], out), b.not_used()))
  });

  let probe = TestSubscriber::manual_probe();
  let mut b = GraphDsl::new();
  let sink = add(&mut b, Sink::from_subscriber(probe.clone()).graph());
  let pm3 = add(&mut b, &pick_max_of_three);
  for (index, element) in [1, 2, 3].into_iter().enumerate() {
    let single = add(&mut b, Source::single(element).graph());
    b.from(single).to(pm3.in_port(index)).expect("the inlet is free");
  }
  b.from(pm3.outlet()).zip_with_index().expect("the outlet is free").to(sink).expect("the inlet is free");
  RunnableGraph::from_graph(b.build_closed().expect("a closed graph")).run(&mat).expect("the stream runs");

  let subscription = probe.expect_subscription();
  subscription.request(1).expect("request");
  probe.expect_next((3, 0));
  probe.expect_complete();
}
