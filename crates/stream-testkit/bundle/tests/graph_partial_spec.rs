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

//! Port of `stream-tests/.../scaladsl/GraphPartialSpec.scala` (Pekko v2.0.0).
//!
//! `ZipWith(_ + _)` is a `Zip` followed by a map, as in the port of `GraphMatValueSpec`, because fraktor has
//! no `ZipWith` junction yet. A graph that `createGraph` imports joins the builder with `add_to`.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, RunnableGraph, Sink, Source},
  graph_ops::{junction::Broadcast, zip_unzip::Zip, GraphDsl, GraphFlow, GraphFragment},
  operators::{basic_sources_sinks::SinkValue, AccumulateStage},
  shape::{FlowShape, Inlet, Outlet, Shape},
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::StreamTestKit;

use super::{
  interpreter_spec::grouped,
  stage_blueprint::{await_result, head},
  stream_system::StreamSystem,
};

/// `StreamSpec("pekko.stream.materializer.initial-input-buffer-size = 2")` (`GraphPartialSpec.scala:24-26`).
/// The maximum stays at the 16 of `reference.conf:18`.
fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid input buffer"))
}

/// Runs `case` on a system of its own and checks that no stage outlives it (`StreamSpec.scala:60-69`).
pub(crate) fn run_case(case: impl FnOnce(&StreamSystem)) {
  let system = stream_system();
  StreamTestKit::assert_all_stages_stopped(&system, || case(&system));
}

/// Adds `graph` and drops its materialized value (`Builder.add`).
pub(crate) fn add<S: Shape, M: Send + 'static>(b: &mut GraphDsl, graph: &GraphFragment<S, M>) -> S {
  let (shape, mat) = graph.add_to(b).expect("the graph joins the builder");
  b.discard(mat).expect("the value belongs to the builder");
  shape
}

/// `outlet.grouped(size) ~> inlet`.
pub(crate) fn connect_grouped(b: &mut GraphDsl, outlet: Outlet<i32>, size: u64, inlet: Inlet<Vec<i32>>) {
  let groups = add(b, grouped(size).graph());
  b.from(outlet).via(&groups).expect("the flow is free").to(inlet).expect("the inlet is free");
}

/// `ZipWith((a: Int, b: Int) => a + b)`.
fn add_zip_with_sum(b: &mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<i32>) {
  let zip = b.add(Zip::<i32, i32>::new());
  let sum = add(b, Flow::from_function(|(left, right): (i32, i32)| left + right).graph());
  b.connect(zip.out(), sum.inlet()).expect("both ports are free");
  (zip.in0(), zip.in1(), sum.outlet())
}

/// `Sink.fold[Int, Int](0)(_ + _)`.
fn summer() -> Sink<i32, SinkValue<i32>> {
  Flow::from_graph(GraphFlow::from_flow_stage(AccumulateStage::fold(0, |sum, element: i32| *sum += element)))
    .to_mat(head(), Keep::right)
}

/// Runs `Source(List(1, 2, 3)) ~> d1 ~> d2`, groups the result into `Sink.head`, and keeps the three
/// materialized values (`GraphPartialSpec.scala:41-49,65-73,98-106`).
fn run_twice<M: Send + 'static>(system: &StreamSystem, doubler: &GraphFlow<i32, i32, M>) -> (M, M, Vec<i32>) {
  let mut b = GraphDsl::new();
  let (d1, value1) = doubler.add_to(&mut b).unwrap();
  let (d2, value2) = doubler.add_to(&mut b).unwrap();
  let (sink, result) = head().graph().add_to(&mut b).unwrap();
  let values = b.combine(value1, value2, Keep::both).unwrap();
  let values = b.combine(values, result, |(sub1, sub2), result| (sub1, sub2, result)).unwrap();

  let source = add(&mut b, Source::from_vec(vec![1, 2, 3]).graph());
  b.from(source).to(d1.inlet()).unwrap();
  b.from(d1.outlet()).to(d2.inlet()).unwrap();
  connect_grouped(&mut b, d2.outlet(), 100, sink);

  let (sub1, sub2, result) = RunnableGraph::from_graph(b.build(values).unwrap()).run(system).unwrap();
  (sub1, sub2, await_result(&result))
}

/// GraphDSL.partial must: be able to build and reuse simple partial graphs (`GraphPartialSpec.scala:31-52`).
#[test]
fn be_able_to_build_and_reuse_simple_partial_graphs() {
  run_case(|system| {
    let doubler = GraphFlow::new(|b| {
      let bcast = b.add(Broadcast::new(2, false).expect("two outputs"));
      let (in0, in1, out) = add_zip_with_sum(b);

      b.from(bcast.out(0)).to(in0)?;
      b.from(bcast.out(1)).to(in1)?;
      Ok((FlowShape::new(bcast.inlet(), out), b.not_used()))
    });

    let (NotUsed, NotUsed, result) = run_twice(system, &doubler);

    assert_eq!(result, [4, 8, 12]);
  });
}

/// GraphDSL.partial must: be able to build and reuse simple materializing partial graphs
/// (`GraphPartialSpec.scala:54-78`).
#[test]
fn be_able_to_build_and_reuse_simple_materializing_partial_graphs() {
  run_case(|system| {
    let doubler = GraphFlow::new(|b| {
      let (sink, value) = head().graph().add_to(b)?;
      let bcast = b.add(Broadcast::new(3, false).expect("three outputs"));
      let (in0, in1, out) = add_zip_with_sum(b);

      b.from(bcast.out(0)).to(in0)?;
      b.from(bcast.out(1)).to(in1)?;
      connect_grouped(b, bcast.out(2), 100, sink);
      Ok((FlowShape::new(bcast.inlet(), out), value))
    });
    let (sub1, sub2, result) = run_twice(system, &doubler);

    assert_eq!(result, [4, 8, 12]);
    assert_eq!(await_result(&sub1), [1, 2, 3]);
    assert_eq!(await_result(&sub2), [2, 4, 6]);
  });
}

/// GraphDSL.partial must: be able to build and reuse complex materializing partial graphs
/// (`GraphPartialSpec.scala:80-113`).
#[test]
fn be_able_to_build_and_reuse_complex_materializing_partial_graphs() {
  run_case(|system| {
    let doubler = GraphFlow::new(|b| {
      let (s1, value1) = summer().graph().add_to(b)?;
      let (s2, value2) = summer().graph().add_to(b)?;
      let bcast = b.add(Broadcast::new(3, false).expect("three outputs"));
      let bcast2 = b.add(Broadcast::new(2, false).expect("two outputs"));
      let (in0, in1, out) = add_zip_with_sum(b);

      b.from(bcast.out(0)).to(in0)?;
      b.from(bcast.out(1)).to(in1)?;
      b.from(bcast.out(2)).to(s1)?;

      b.from(out).to(bcast2.inlet())?;
      b.from(bcast2.out(0)).to(s2)?;

      Ok((FlowShape::new(bcast.inlet(), bcast2.out(1)), b.combine(value1, value2, Keep::both)?))
    });
    let (sub1, sub2, result) = run_twice(system, &doubler);

    assert_eq!(result, [4, 8, 12]);
    assert_eq!(await_result(&sub1.0), 6);
    assert_eq!(await_result(&sub1.1), 12);
    assert_eq!(await_result(&sub2.0), 12);
    assert_eq!(await_result(&sub2.1), 24);
  });
}

/// GraphDSL.partial must: be able to expose the ports of imported graphs (`GraphPartialSpec.scala:115-131`).
#[test]
fn be_able_to_expose_the_ports_of_imported_graphs() {
  run_case(|system| {
    let p = GraphFlow::new(|b| {
      let (flow, value) = Flow::from_function(|element: i32| element + 1).graph().add_to(b)?;
      Ok((FlowShape::new(flow.inlet(), flow.outlet()), value))
    });
    let mut b = GraphDsl::new();
    let (sink, value) = head().graph().add_to(&mut b).unwrap();
    let (flow, unused) = p.add_to(&mut b).unwrap();
    let value = b.combine(value, unused, Keep::left).unwrap();
    let source = add(&mut b, Source::single(0).graph());
    b.from(source).to(flow.inlet()).unwrap();
    b.from(flow.outlet()).to(sink).unwrap();
    let fut = RunnableGraph::from_graph(b.build(value).unwrap()).run(system).unwrap();

    assert_eq!(await_result(&fut), 1);
  });
}
