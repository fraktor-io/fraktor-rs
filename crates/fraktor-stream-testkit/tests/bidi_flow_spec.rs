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

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  graph_ops::{BidiFlow, Broadcast, FlowShape, GraphDsl, GraphFlow, GraphFragment, Merge},
};
use fraktor_stream_testkit::testkit::{GraphSeqSink, GraphVecSource};

fn bidi() -> BidiFlow<i32, i64, Vec<u8>, String, ()> {
  BidiFlow::from_flows(GraphFlow::from_fn(|x| i64::from(x) + 2), GraphFlow::from_fn(|x| String::from_utf8(x).unwrap()))
}

fn inverse() -> BidiFlow<i64, i32, String, Vec<u8>, ()> {
  BidiFlow::from_flows(GraphFlow::from_fn(|x| i32::try_from(x).unwrap() + 2), GraphFlow::from_fn(String::into_bytes))
}

fn run<I: Send + 'static, O: Clone + Send + 'static, M: 'static>(
  flow: GraphFlow<I, O, M>,
  input: Vec<I>,
) -> (Vec<O>, M) {
  let mut b = GraphDsl::new();
  let (shape, mat) = flow.add_to(&mut b).unwrap();
  let source = b.add(GraphVecSource::new(input));
  let sink = GraphSeqSink::new();
  let target = b.add(sink.clone());
  b.connect(source, shape.inlet()).unwrap();
  b.connect(shape.outlet(), target).unwrap();
  let mut graph = b.build().unwrap();
  graph.init();
  graph.execute(10_000);
  assert_eq!(sink.terminal(), Some(Ok(())));
  assert!(graph.is_completed());
  (sink.elements(), mat)
}

#[test]
fn work_top_bottom_in_isolation() {
  let mut b = GraphDsl::new();
  let (shape, ()) = bidi().add_to(&mut b).unwrap();
  let (left, ()) = GraphFragment::from_stage(GraphVecSource::new([1])).add_to(&mut b).unwrap();
  let (right, ()) = GraphFragment::from_stage(GraphVecSource::new([b"Hello World".to_vec()])).add_to(&mut b).unwrap();
  let top_sink = GraphSeqSink::new();
  let bottom_sink = GraphSeqSink::new();
  let top = b.add(top_sink.clone());
  let bottom = b.add(bottom_sink.clone());
  b.connect(left, shape.top().inlet()).unwrap();
  b.connect(shape.top().outlet(), top).unwrap();
  b.connect(right, shape.bottom().inlet()).unwrap();
  b.connect(shape.bottom().outlet(), bottom).unwrap();
  let mut graph = b.build().unwrap();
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

type MaterializedBidi = BidiFlow<i32, i64, Vec<u8>, String, GraphSeqSink<i32>>;

fn bidi_mat() -> MaterializedBidi {
  BidiFlow::new(|b, _attrs| {
    let source = b.add(GraphVecSource::new([42]));
    let observation = GraphSeqSink::new();
    let sink = b.add(observation.clone());
    b.connect(source, sink)?;
    let (shape, ()) = bidi().add_to(b)?;
    Ok((shape, observation))
  })
}

#[test]
fn materialize_to_its_value() {
  let left = GraphFlow::from_fn(|x: String| x.parse::<i32>().unwrap());
  let right = GraphFlow::from_fn(|x: i64| format!("Hello {x}").into_bytes());
  let closed = left.join_bidi_mat(bidi_mat(), |(), mat| mat).join_mat(right, |mat, ()| mat);
  let mut b = GraphDsl::new();
  let ((), observation) = closed.add_to(&mut b).unwrap();
  let mut graph = b.build().unwrap();
  graph.init();
  graph.execute(100);
  assert_eq!(observation.elements(), [42]);
}

#[test]
fn combine_materialization_values() {
  let left = GraphFlow::new(|b, _attrs| {
    let source = b.add(GraphVecSource::new([1]));
    let broadcast = b.add(Broadcast::new(2, false).unwrap());
    let merge = b.add(Merge::new(2, false).unwrap());
    let observation = GraphSeqSink::new();
    let sink = b.add(observation.clone());
    let (flow, ()) = GraphFlow::from_fn(|x: String| x.parse::<i32>().unwrap()).add_to(b)?;
    b.connect(source, broadcast.inlet())?;
    b.connect(broadcast.out(0), sink)?;
    b.connect(broadcast.out(1), merge.in_port(0))?;
    b.connect(flow.outlet(), merge.in_port(1))?;
    Ok((FlowShape::new(flow.inlet(), merge.outlet()), observation))
  });
  let right = GraphFlow::new(|b, _attrs| {
    let source = b.add(GraphVecSource::new([b"10".to_vec()]));
    let observation = GraphSeqSink::<i64>::new();
    let sink = b.add(observation.clone());
    Ok((FlowShape::new(sink, source), observation))
  });

  let closed = left.join_bidi_mat(bidi_mat(), |l, m| (l, m)).join_mat(right, |lm, r| (lm, r));
  let mut b = GraphDsl::new();
  let ((), ((l, m), r)) = closed.add_to(&mut b).unwrap();
  let mut graph = b.build().unwrap();
  graph.init();
  graph.execute(100);
  assert!(graph.is_completed());
  assert_eq!(l.elements(), [1]);
  assert_eq!(m.elements(), [42]);
  let mut observed = r.elements();
  observed.sort_unstable();
  assert_eq!(observed, [3, 12]);
}

#[test]
fn suitably_override_attribute_handling_methods() {
  let flow = bidi().async_boundary().add_attributes(Attributes::none()).named("name");
  assert_eq!(flow.attributes().name_lifted().as_deref(), Some("name"));
  assert!(flow.attributes().is_async());
}

#[test]
fn semi_shortcuted_atop_with_identity_still_works() {
  let no_mat = BidiFlow::from_flows(
    GraphFlow::identity().map_materialized_value(|()| "top"),
    GraphFlow::identity().map_materialized_value(|()| "bottom"),
  )
  .join(GraphFlow::identity());
  assert_eq!(run(no_mat, vec![1]), (vec![1], ()));

  let pipe = || {
    BidiFlow::from_flows(GraphFlow::from_fn(|x: i64| x + 1), GraphFlow::from_fn(|x: i64| x + 1))
      .map_materialized_value(|()| "bidi-matval")
  };
  let identity = BidiFlow::<i64, i64, i64, i64, ()>::identity;
  let verify = |flow| run(flow, vec![1, 2]);
  let keep_left = identity().atop_mat(pipe(), |empty, _| empty).join(GraphFlow::identity());
  assert_eq!(run(keep_left, vec![1, 2]), (vec![3, 4], ()));
  let keep_none = identity().atop_mat(pipe(), |_, _| ()).join(GraphFlow::identity());
  assert_eq!(run(keep_none, vec![1, 2]), (vec![3, 4], ()));
  let keep_right = identity().atop_mat(pipe(), |_, mat| mat).join(GraphFlow::identity());
  assert_eq!(verify(keep_right), (vec![3, 4], "bidi-matval"));
  let keep_left = pipe().atop_mat(identity(), |mat, _| mat).join(GraphFlow::identity());
  assert_eq!(verify(keep_left), (vec![3, 4], "bidi-matval"));
  let keep_none = pipe().atop_mat(identity(), |_, _| ()).join(GraphFlow::identity());
  assert_eq!(run(keep_none, vec![1, 2]), (vec![3, 4], ()));
  let keep_right = pipe().atop_mat(identity(), |_, empty| empty).join(GraphFlow::identity());
  assert_eq!(run(keep_right, vec![1, 2]), (vec![3, 4], ()));
}
