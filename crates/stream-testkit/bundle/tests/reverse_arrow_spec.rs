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

//! Ports of the typed reverse-arrow cases of ReverseArrowSpec.scala (Pekko v2.0.0).
//!
//! `SinkShape` is an [`Inlet`] and `SourceShape` an [`Outlet`] here, and a blueprint joins the
//! builder before it is wired, which `<~` does upstream in one step (`Graph.scala:1896-1927`). The
//! arrows that must not compile, `not work from Source` among them, are the `compile_fail` examples
//! of [`GraphDsl::to`].

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, RunnableGraph, Sink, Source},
  graph_ops::{
    junction::{Broadcast, Merge},
    GraphDsl, GraphFlow, Mat,
  },
  shape::{FlowShape, Inlet, Outlet},
  stage::MaterializationEnv,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::harness::GraphSeqResult;
use fraktor_stream_testkit::testkit::graph::{GraphSeqSink, GraphVecSource};
use fraktor_stream_testkit::testkit::TestSubscriber;

use super::stream_system::StreamSystem;

fn source() -> Source<i32> {
  Source::from_vec(vec![1, 2, 3])
}

/// Adds `source` and drops its materialized value (`Builder.add`).
fn add_source(b: &mut GraphDsl, source: &Source<i32>) -> Outlet<i32> {
  let (outlet, mat) = source.graph().add_to(b).unwrap();
  b.discard(mat).unwrap();
  outlet
}

/// Adds `flow` and drops its materialized value (`Builder.add`).
fn add_flow(b: &mut GraphDsl, flow: &Flow<i32, i32, NotUsed>) -> FlowShape<i32, i32> {
  let (shape, mat) = flow.graph().add_to(b).unwrap();
  b.discard(mat).unwrap();
  shape
}

fn execute(builder: GraphDsl, observed: Mat<GraphSeqResult<i32>>) {
  let (mut graph, observed) = builder.build(observed).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  graph.init();
  graph.execute(1000);
  assert_eq!(observed.elements(), [1, 2, 3]);
  assert_eq!(observed.terminal(), Some(Ok(())));
  assert!(graph.is_completed());
}

/// `ReverseArrowSpec.scala:31-40`.
#[test]
fn work_from_inlets() {
  let mut b = GraphDsl::new();
  let (s, observed) = b.add_mat(GraphSeqSink::new());
  let inlet: Inlet<i32> = s;
  let outlet = add_source(&mut b, &source());
  b.to(inlet).from(outlet).unwrap();
  execute(b, observed);
}

/// `ReverseArrowSpec.scala:42-51`.
#[test]
fn work_from_sink_shape() {
  let mut b = GraphDsl::new();
  let (s, observed) = b.add_mat(GraphSeqSink::new());
  let outlet = add_source(&mut b, &source());
  b.to(s).from(outlet).unwrap();
  execute(b, observed);
}

/// `ReverseArrowSpec.scala:53-64`.
#[test]
fn work_from_sink() {
  let mat = StreamSystem::start();
  let sub = TestSubscriber::manual_probe();
  let mut b = GraphDsl::new();
  let (inlet, unused) = Sink::from_subscriber(sub.clone()).graph().add_to(&mut b).unwrap();
  b.discard(unused).unwrap();
  let outlet = add_source(&mut b, &source());
  b.to(inlet).from(outlet).unwrap();
  RunnableGraph::from_graph(b.build_closed().unwrap()).run(&mat).unwrap();
  sub.expect_subscription().request(10).unwrap();
  sub.expect_next_n_elements([1, 2, 3]).expect_complete();
}

/// `ReverseArrowSpec.scala:66-73`; `o <~ source` is a `compile_fail` example of `GraphDsl::to`.
#[test]
fn not_work_from_outlets() {
  let mut b = GraphDsl::new();
  let o: Outlet<i32> = add_source(&mut b, &source());
  let (sink, observed) = b.add_mat(GraphSeqSink::new());
  b.to(sink).from(o).unwrap();
  execute(b, observed);
}

/// `ReverseArrowSpec.scala:75-82`; `o <~ source` is a `compile_fail` example of `GraphDsl::to`.
#[test]
fn not_work_from_source_shape() {
  let mut b = GraphDsl::new();
  let o = b.add(GraphVecSource::new([1, 2, 3]));
  let (sink, observed) = b.add_mat(GraphSeqSink::new());
  b.to(sink).from(o).unwrap();
  execute(b, observed);
}

/// `ReverseArrowSpec.scala:88-99`.
#[test]
fn work_from_flow_shape() {
  let mut b = GraphDsl::new();
  let (s, observed) = b.add_mat(GraphSeqSink::new());
  let f = add_flow(&mut b, &Flow::from_graph(GraphFlow::identity()));
  let outlet = add_source(&mut b, &source());
  b.to(f.inlet()).from(outlet).unwrap();
  b.from(f.outlet()).to(s).unwrap();
  execute(b, observed);
}

/// `ReverseArrowSpec.scala:101-113`.
#[test]
fn work_from_uniform_fan_in_shape() {
  let mut b = GraphDsl::new();
  let (s, observed) = b.add_mat(GraphSeqSink::new());
  let f = b.add(Merge::new(2, false).unwrap());
  let first = add_source(&mut b, &source());
  assert_eq!(b.connect_to_fan_in(first, &f).unwrap(), f.in_port(0));
  let second = add_source(&mut b, &Source::from_vec(Vec::new()));
  assert_eq!(b.connect_to_fan_in(second, &f).unwrap(), f.in_port(1));
  b.from(f.outlet()).to(s).unwrap();
  execute(b, observed);
}

/// `ReverseArrowSpec.scala:115-127`.
#[test]
fn work_from_uniform_fan_out_shape() {
  let mut b = GraphDsl::new();
  let (s, observed) = b.add_mat(GraphSeqSink::new());
  let f = b.add(Broadcast::new(2, false).unwrap());
  let outlet = add_source(&mut b, &source());
  b.to(f.inlet()).from(outlet).unwrap();
  let (ignore, completion) = Sink::ignore().graph().add_to(&mut b).unwrap();
  b.discard(completion).unwrap();
  assert_eq!(b.connect_from_fan_out(&f, ignore).unwrap(), f.out(0));
  assert_eq!(b.connect_from_fan_out(&f, s).unwrap(), f.out(1));
  execute(b, observed);
}

/// `ReverseArrowSpec.scala:141-151`.
#[test]
fn work_towards_source_shape() {
  let mut b = GraphDsl::new();
  let (s, observed) = b.add_mat(GraphSeqSink::new());
  let o = b.add(GraphVecSource::new([1, 2, 3]));
  b.to(s).from(o).unwrap();
  execute(b, observed);
}

/// `ReverseArrowSpec.scala:153-162`.
#[test]
fn work_towards_source() {
  let mut b = GraphDsl::new();
  let (s, observed) = b.add_mat(GraphSeqSink::new());
  let outlet = add_source(&mut b, &source());
  b.to(s).from(outlet).unwrap();
  execute(b, observed);
}

/// `ReverseArrowSpec.scala:191-204`. The merge is wired to `s` by the first arrow of the two that fail.
#[test]
fn fail_towards_already_full_uniform_fan_in_shape() {
  let mut b = GraphDsl::new();
  let (s, observed) = b.add_mat(GraphSeqSink::new());
  let f = b.add(Merge::new(2, false).unwrap());
  let src = add_source(&mut b, &source());
  let empty = add_source(&mut b, &Source::from_vec(Vec::new()));
  b.from(empty).to_fan_in(&f).unwrap();
  b.from(src).to_fan_in(&f).unwrap();
  let error = b.to(s).from_fan_in(&f).unwrap().from(src).unwrap_err();
  assert!(error.to_string().contains("no more inlets free"), "{error}");
  assert_eq!(error.to_string(), "no more inlets free on UniformFanInShape(Merge)");
  execute(b, observed);
}

/// `ReverseArrowSpec.scala:220-235`.
#[test]
fn fail_towards_already_full_uniform_fan_out_shape() {
  let mut b = GraphDsl::new();
  let (s, observed) = b.add_mat(GraphSeqSink::new());
  let f = b.add(Broadcast::new(2, false).unwrap());
  let (sink2, completion) = Sink::ignore().graph().add_to(&mut b).unwrap();
  b.discard(completion).unwrap();
  let src = add_source(&mut b, &source());
  b.from(src).to(f.inlet()).unwrap();
  b.to(sink2).from_fan_out(&f).unwrap();
  b.to(s).from_fan_out(&f).unwrap();
  let error = b.to(f.inlet()).from(src).unwrap_err();
  assert!(error.to_string().contains("[IterableSource.out] is already connected"), "{error}");
  execute(b, observed);
}

/// `ReverseArrowSpec.scala:237-246`.
#[test]
fn work_across_a_flow() {
  let mut b = GraphDsl::new();
  let (s, observed) = b.add_mat(GraphSeqSink::new());
  let flow = add_flow(&mut b, &Flow::from_graph(GraphFlow::identity()));
  let outlet = add_source(&mut b, &source());
  b.to(s).from_flow(&flow).unwrap().from(outlet).unwrap();
  execute(b, observed);
}

#[test]
fn work_towards_outlets() {
  let mut b = GraphDsl::new();
  let (target, observed) = b.add_mat(GraphSeqSink::new());
  let source = b.add(GraphVecSource::new([1, 2, 3]));
  b.to(target).from(source).unwrap();
  execute(b, observed);
}

#[test]
fn work_towards_flow_shape() {
  let mut b = GraphDsl::new();
  let (sink, observed) = b.add_mat(GraphSeqSink::new());
  let (flow, flow_mat) = GraphFlow::identity().add_to(&mut b).unwrap();
  b.discard(flow_mat).unwrap();
  let source = b.add(GraphVecSource::new([1, 2, 3]));
  b.to(sink).from(flow.outlet()).unwrap();
  b.from(source).to(flow.inlet()).unwrap();
  execute(b, observed);
}

#[test]
fn work_across_a_flow_shape() {
  for reverse in [false, true] {
    let mut b = GraphDsl::new();
    let (target, observed) = b.add_mat(GraphSeqSink::new());
    let (flow, flow_mat) =
      GraphFlow::from_fn(|element: String| element.parse::<i32>().unwrap()).add_to(&mut b).unwrap();
    b.discard(flow_mat).unwrap();
    let source = b.add(GraphVecSource::new(["1".to_string(), "2".to_string(), "3".to_string()]));
    if reverse {
      b.to(target).from_flow(&flow).unwrap().from(source).unwrap();
    } else {
      b.from(source).via(&flow).unwrap().to(target).unwrap();
    }
    execute(b, observed);
  }
}

#[test]
fn work_towards_uniform_fan_in_shape() {
  let mut b = GraphDsl::new();
  let (sink, observed) = b.add_mat(GraphSeqSink::new());
  let stage = b.add(Merge::new(2, false).unwrap());
  let first = b.add(GraphVecSource::new([]));
  let second = b.add(GraphVecSource::new([1, 2, 3]));
  b.to(sink).from(stage.outlet()).unwrap();
  b.from(first).to_fan_in(&stage).unwrap();
  b.from(second).to_fan_in(&stage).unwrap();
  execute(b, observed);
}

#[test]
fn work_towards_uniform_fan_out_shape() {
  let mut b = GraphDsl::new();
  let (sink, observed) = b.add_mat(GraphSeqSink::new());
  let second_sink = b.add(GraphSeqSink::new());
  let stage = b.add(Broadcast::new(2, false).unwrap());
  let source = b.add(GraphVecSource::new([1, 2, 3]));
  assert_eq!(b.to(sink).from_fan_out(&stage).unwrap(), stage.out(0));
  assert_eq!(b.to(second_sink).from_fan_out(&stage).unwrap(), stage.out(1));
  b.from(source).to(stage.inlet()).unwrap();
  execute(b, observed);
}

#[test]
fn reject_automatic_wiring_when_every_output_is_already_connected() {
  let mut b = GraphDsl::new();
  let stage = b.add(Broadcast::<i32>::new(2, false).unwrap());
  let targets = [b.add(GraphSeqSink::new()), b.add(GraphSeqSink::new()), b.add(GraphSeqSink::new())];
  for target in &targets[..2] {
    b.to(*target).from_fan_out(&stage).unwrap();
  }
  let error = b.to(targets[2]).from_fan_out(&stage).unwrap_err();
  assert_eq!(error.to_string(), "no more outlets free on UniformFanOutShape(Broadcast)");
}

/// `<~ fanOut` looks for a free outlet before it asks the arrow for its inlet (`Graph.scala:1903-1909`),
/// so a full fan-out hides the error of a disabled arrow (`Graph.scala:1973-1975`).
#[test]
fn report_a_full_fan_out_before_the_error_of_a_disabled_reverse_arrow() {
  for (full, message) in [
    (true, "no more outlets free on UniformFanOutShape(Broadcast)"),
    (false, "no more inlets free on UniformFanInShape(Merge)"),
  ] {
    let mut b = GraphDsl::new();
    let merge = b.add(Merge::<i32>::new(1, false).unwrap());
    let broadcast = b.add(Broadcast::<i32>::new(1, false).unwrap());
    let targets = [b.add(GraphSeqSink::new()), b.add(GraphSeqSink::new())];
    let source = b.add(GraphVecSource::new([1, 2, 3]));
    b.from(source).to_fan_in(&merge).unwrap();
    if full {
      b.to(targets[1]).from_fan_out(&broadcast).unwrap();
    }
    let error = b.to(targets[0]).from_fan_in(&merge).unwrap().from_fan_out(&broadcast).unwrap_err();
    assert_eq!(error.to_string(), message);
    assert_eq!(b.is_outlet_wired(broadcast.out(0)), full);
  }
}
