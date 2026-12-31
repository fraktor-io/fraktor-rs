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

//! Port of BidiFlowSpec.scala (Pekko v2.0.0).

extern crate fraktor_actor;

use std::{
  fmt::Debug,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  error::StreamError,
  graph_ops::{
    junction::{Broadcast, Merge},
    BidiFlow, GraphDsl, GraphFlow, GraphFragment, GraphStage,
  },
  shape::{BidiShape, FlowShape, Inlet, Outlet},
  stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::graph::harness::GraphSeqResult;
use fraktor_stream_testkit::testkit::graph::{GraphSeqSink, GraphVecSource};

fn bidi() -> BidiFlow<i32, i64, Vec<u8>, String, NotUsed> {
  BidiFlow::from_flows(GraphFlow::from_fn(|x| i64::from(x) + 2), GraphFlow::from_fn(|x| String::from_utf8(x).unwrap()))
}

fn inverse() -> BidiFlow<i64, i32, String, Vec<u8>, NotUsed> {
  BidiFlow::from_flows(GraphFlow::from_fn(|x| i32::try_from(x).unwrap() + 2), GraphFlow::from_fn(String::into_bytes))
}

fn run<I: Clone + Send + Sync + 'static, O: Clone + Send + 'static, M: Send + 'static>(
  flow: GraphFlow<I, O, M>,
  input: Vec<I>,
) -> (Vec<O>, M) {
  let mut b = GraphDsl::new();
  let (shape, mat) = flow.add_to(&mut b).unwrap();
  let source = b.add(GraphVecSource::new(input));
  let (target, sink_mat) = b.add_mat(GraphSeqSink::new());
  b.connect(source, shape.inlet()).unwrap();
  b.connect(shape.outlet(), target).unwrap();
  let both = b.combine(sink_mat, mat, |sink, m| (sink, m)).unwrap();
  let (mut graph, (sink, mat)) = b.build(both).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  graph.init();
  graph.execute(10_000);
  assert_eq!(sink.terminal(), Some(Ok(())));
  assert!(graph.is_completed());
  (sink.elements(), mat)
}

#[test]
fn work_top_bottom_in_isolation() {
  let mut b = GraphDsl::new();
  let (shape, bidi_mat) = bidi().add_to(&mut b).unwrap();
  b.discard(bidi_mat).unwrap();
  let (left, left_mat) = GraphFragment::from_stage(GraphVecSource::new([1])).add_to(&mut b).unwrap();
  b.discard(left_mat).unwrap();
  let (right, right_mat) =
    GraphFragment::from_stage(GraphVecSource::new([b"Hello World".to_vec()])).add_to(&mut b).unwrap();
  b.discard(right_mat).unwrap();
  let (top, top_mat) = b.add_mat(GraphSeqSink::new());
  let (bottom, bottom_mat) = b.add_mat(GraphSeqSink::new());
  b.connect(left, shape.top().inlet()).unwrap();
  b.connect(shape.top().outlet(), top).unwrap();
  b.connect(right, shape.bottom().inlet()).unwrap();
  b.connect(shape.bottom().outlet(), bottom).unwrap();
  let both = b.combine(top_mat, bottom_mat, |t, bt| (t, bt)).unwrap();
  let (mut graph, (top_sink, bottom_sink)) = b.build(both).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  graph.init();
  graph.execute(100);
  assert!(graph.is_completed());
  assert_eq!(top_sink.elements(), [3]);
  assert_eq!(bottom_sink.elements(), ["Hello World"]);
}

#[test]
fn work_as_a_flow_open_on_the_left() {
  let flow = bidi().join(GraphFlow::from_fn(|x| format!("Hello {x}").into_bytes()));
  assert_eq!(run(flow, vec![1, 2, 3]).0, ["Hello 3", "Hello 4", "Hello 5"]);
}

#[test]
fn work_as_a_flow_open_on_the_right() {
  let flow = GraphFlow::from_fn(|x: String| x.parse::<i32>().unwrap()).join_bidi(bidi());
  assert_eq!(run(flow, vec![b"1".to_vec(), b"2".to_vec()]).0, [3, 4]);
}

#[test]
fn work_when_atop_its_inverse() {
  let flow = bidi().atop(inverse()).join(GraphFlow::from_fn(|x: i32| x.to_string()));
  assert_eq!(run(flow, vec![1, 2, 3]).0, ["5", "6", "7"]);
}

#[test]
fn work_when_reversed() {
  let flow = GraphFlow::from_fn(|x: i32| x.to_string()).join_bidi(inverse().reversed()).join_bidi(bidi().reversed());
  assert_eq!(run(flow, vec![1, 2, 3]).0, ["5", "6", "7"]);
}

type MaterializedBidi = BidiFlow<i32, i64, Vec<u8>, String, GraphSeqResult<i32>>;

fn bidi_mat() -> MaterializedBidi {
  BidiFlow::new(|b| {
    let source = b.add(GraphVecSource::new([42]));
    let (sink, observation) = b.add_mat(GraphSeqSink::new());
    b.connect(source, sink)?;
    let (shape, bidi_mat) = bidi().add_to(b)?;
    b.discard(bidi_mat)?;
    Ok((shape, observation))
  })
}

#[test]
fn materialize_to_its_value() {
  let left = GraphFlow::from_fn(|x: String| x.parse::<i32>().unwrap());
  let right = GraphFlow::from_fn(|x: i64| format!("Hello {x}").into_bytes());
  let closed = left.join_bidi_mat(bidi_mat(), |NotUsed, mat| mat).join_mat(right, |mat, NotUsed| mat);
  let mut b = GraphDsl::new();
  let ((), observation_mat) = closed.add_to(&mut b).unwrap();
  let (mut graph, observation) = b.build(observation_mat).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  graph.init();
  graph.execute(100);
  assert_eq!(observation.elements(), [42]);
}

#[test]
fn combine_materialization_values() {
  let left = GraphFlow::new(|b| {
    let source = b.add(GraphVecSource::new([1]));
    let broadcast = b.add(Broadcast::new(2, false).unwrap());
    let merge = b.add(Merge::new(2, false).unwrap());
    let (sink, observation) = b.add_mat(GraphSeqSink::new());
    let (flow, flow_mat) = GraphFlow::from_fn(|x: String| x.parse::<i32>().unwrap()).add_to(b)?;
    b.discard(flow_mat)?;
    b.connect(source, broadcast.inlet())?;
    b.connect(broadcast.out(0), sink)?;
    b.connect(broadcast.out(1), merge.in_port(0))?;
    b.connect(flow.outlet(), merge.in_port(1))?;
    Ok((FlowShape::new(flow.inlet(), merge.outlet()), observation))
  });
  let right = GraphFlow::new(|b| {
    let source = b.add(GraphVecSource::new([b"10".to_vec()]));
    let (sink, observation) = b.add_mat(GraphSeqSink::<i64>::new());
    Ok((FlowShape::new(sink, source), observation))
  });

  let closed = left.join_bidi_mat(bidi_mat(), |l, m| (l, m)).join_mat(right, |lm, r| (lm, r));
  let mut b = GraphDsl::new();
  let ((), root) = closed.add_to(&mut b).unwrap();
  let (mut graph, ((l, m), r)) = b.build(root).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  graph.init();
  graph.execute(100);
  assert!(graph.is_completed());
  assert_eq!(l.elements(), [1]);
  assert_eq!(m.elements(), [42]);
  let mut observed = r.elements();
  observed.sort_unstable();
  assert_eq!(observed, [3, 12]);
}

#[derive(Debug, PartialEq, Eq)]
struct ObservedBidiAttrs {
  name: Option<String>,
  is_async: bool,
  dispatcher: Option<String>,
  cancellation: CancellationStrategy,
}

struct AttributeObservingBidi {
  observed: Arc<Mutex<Option<ObservedBidiAttrs>>>,
}

impl GraphStage for AttributeObservingBidi {
  type Mat = NotUsed;
  type Shape = BidiShape<i32, i32, i32, i32>;

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    2
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    BidiShape::new(
      FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
      FlowShape::new(Inlet::new(stage, 1), Outlet::new(stage, 1)),
    )
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let attrs = cx.inherited();
    let entry = ObservedBidiAttrs {
      name: attrs.name_lifted(),
      is_async: attrs.is_async(),
      dispatcher: attrs.get::<DispatcherAttribute>().map(|d| d.dispatcher().to_owned()),
      cancellation: attrs.effective_cancellation_strategy(),
    };
    *self.observed.lock().unwrap() = Some(entry);
    let mut logic = StageLogic::new(in_connections, out_connections);
    for index in 0..2 {
      logic.set_in_handler(index, Box::new(Idle));
      logic.set_out_handler(index, Box::new(Idle));
    }
    Ok((logic, NotUsed))
  }
}

struct Idle;

impl InHandler for Idle {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl OutHandler for Idle {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn suitably_override_attribute_handling_methods() {
  let flow = bidi().async_boundary().add_attributes(Attributes::none()).named("name");
  assert_eq!(flow.attributes().name_lifted().as_deref(), Some("name"));
  assert!(flow.attributes().is_async());

  let observed = Arc::new(Mutex::new(None));
  let inner_bidi = BidiFlow::from_stage(AttributeObservingBidi { observed: observed.clone() })
    .async_boundary()
    .add_attributes(Attributes::dispatcher("inner-disp"))
    .add_attributes(Attributes::cancellation_strategy(CancellationStrategy::FailStage))
    .named("inner");
  let outer_bidi =
    BidiFlow::new(move |b| inner_bidi.add_to(b)).add_attributes(Attributes::dispatcher("outer-disp")).named("outer");

  let mut b = GraphDsl::new();
  let (shape, mat) = outer_bidi.add_to(&mut b).unwrap();
  let top_src = b.add(GraphVecSource::new(Vec::<i32>::new()));
  let top_sink = b.add(GraphSeqSink::<i32>::new());
  let bottom_src = b.add(GraphVecSource::new(Vec::<i32>::new()));
  let bottom_sink = b.add(GraphSeqSink::<i32>::new());
  b.connect(top_src, shape.top().inlet()).unwrap();
  b.connect(shape.top().outlet(), top_sink).unwrap();
  b.connect(bottom_src, shape.bottom().inlet()).unwrap();
  b.connect(shape.bottom().outlet(), bottom_sink).unwrap();

  let closed = b.build(mat).unwrap().named("closed");
  let _ = closed.materialize_islands(&MaterializationEnv::empty()).unwrap();
  assert_eq!(
    *observed.lock().unwrap(),
    Some(ObservedBidiAttrs {
      name: Some(String::from("closed-outer-inner")),
      is_async: true,
      dispatcher: Some(String::from("inner-disp")),
      cancellation: CancellationStrategy::FailStage,
    }),
  );
}

#[test]
fn short_circuit_identity_in_atop() {
  let my_bidi = BidiFlow::from_flows(GraphFlow::from_fn(|x: i64| x + 1), GraphFlow::<Vec<u8>, Vec<u8>, _>::identity());
  let identity = BidiFlow::<i64, i64, Vec<u8>, Vec<u8>, NotUsed>::identity();

  assert!(my_bidi.clone().atop(identity.clone()) == my_bidi);
  assert!(identity.clone().atop_mat(my_bidi.clone(), Keep::right) == my_bidi);

  // optimized but not the same instance (because the materialized value of `my_bidi` is dropped)
  assert!(identity.clone().atop(my_bidi.clone()) != my_bidi);
  assert!(my_bidi.clone().atop_mat(identity, Keep::right) != my_bidi);
}

/// `verify` of the original: joins `atop` with an identity flow and checks elements and value.
fn verify_atop<M: Debug + PartialEq + Send + 'static>(atop: BidiFlow<i64, i64, i64, i64, M>, expected: M) {
  assert_eq!(run(atop.join(GraphFlow::identity()), vec![1, 2]), (vec![3, 4], expected));
}

#[test]
fn semi_shortcuted_atop_with_identity_still_works() {
  let no_mat = BidiFlow::from_flows(
    GraphFlow::identity().map_materialized_value(|NotUsed| "top"),
    GraphFlow::identity().map_materialized_value(|NotUsed| "bottom"),
  )
  .join(GraphFlow::identity());
  assert_eq!(run(no_mat, vec![1]), (vec![1], NotUsed));

  let my_bidi = BidiFlow::from_flows(GraphFlow::from_fn(|x: i64| x + 1), GraphFlow::from_fn(|x: i64| x + 1))
    .map_materialized_value(|NotUsed| "bidi-matval");
  let identity = BidiFlow::<i64, i64, i64, i64, NotUsed>::identity();

  verify_atop(identity.clone().atop_mat(my_bidi.clone(), Keep::left), NotUsed);
  verify_atop(identity.clone().atop_mat(my_bidi.clone(), Keep::none), NotUsed);
  verify_atop(identity.clone().atop_mat(my_bidi.clone(), Keep::right), "bidi-matval");
  verify_atop(identity.clone().atop_mat(my_bidi.clone(), |_, m| m), "bidi-matval");

  verify_atop(my_bidi.clone().atop_mat(identity.clone(), Keep::left), "bidi-matval");
  verify_atop(my_bidi.clone().atop_mat(identity.clone(), Keep::none), NotUsed);
  verify_atop(my_bidi.clone().atop_mat(identity.clone(), Keep::right), NotUsed);
  verify_atop(my_bidi.atop_mat(identity, |m, _| m), "bidi-matval");
}
