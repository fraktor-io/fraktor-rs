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

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::graph_ops::{Broadcast, GraphDsl, GraphFlow, Merge};
use fraktor_stream_testkit::testkit::{GraphSeqSink, GraphVecSource};

fn execute(builder: GraphDsl, observed: &GraphSeqSink<i32>) {
  let mut graph = builder.build().unwrap();
  graph.init();
  graph.execute(1000);
  assert_eq!(observed.elements(), [1, 2, 3]);
  assert_eq!(observed.terminal(), Some(Ok(())));
  assert!(graph.is_completed());
}

#[test]
fn work_towards_outlets() {
  let mut b = GraphDsl::new();
  let observed = GraphSeqSink::new();
  let target = b.add(observed.clone());
  let source = b.add(GraphVecSource::new([1, 2, 3]));
  b.to(target).from(source).unwrap();
  execute(b, &observed);
}

#[test]
fn work_towards_flow_shape() {
  let mut b = GraphDsl::new();
  let observed = GraphSeqSink::new();
  let sink = b.add(observed.clone());
  let (flow, ()) = GraphFlow::identity().add_to(&mut b).unwrap();
  let source = b.add(GraphVecSource::new([1, 2, 3]));
  b.to(sink).from(flow.outlet()).unwrap();
  b.from(source).to(flow.inlet()).unwrap();
  execute(b, &observed);
}

#[test]
fn work_across_a_flow_shape() {
  for reverse in [false, true] {
    let mut b = GraphDsl::new();
    let observed = GraphSeqSink::new();
    let target = b.add(observed.clone());
    let (flow, ()) = GraphFlow::from_fn(|element: String| element.parse::<i32>().unwrap()).add_to(&mut b).unwrap();
    let source = b.add(GraphVecSource::new(["1".to_string(), "2".to_string(), "3".to_string()]));
    if reverse {
      b.to(target).from_flow(&flow).unwrap().from(source).unwrap();
    } else {
      b.from(source).via(&flow).unwrap().to(target).unwrap();
    }
    execute(b, &observed);
  }
}

#[test]
fn work_towards_uniform_fan_in_shape() {
  let mut b = GraphDsl::new();
  let observed = GraphSeqSink::new();
  let sink = b.add(observed.clone());
  let stage = b.add(Merge::new(2, false).unwrap());
  let first = b.add(GraphVecSource::new([]));
  let second = b.add(GraphVecSource::new([1, 2, 3]));
  b.to(sink).from(stage.outlet()).unwrap();
  b.from(first).to_fan_in(&stage).unwrap();
  b.from(second).to_fan_in(&stage).unwrap();
  execute(b, &observed);
}

#[test]
fn work_towards_uniform_fan_out_shape() {
  let mut b = GraphDsl::new();
  let observed = GraphSeqSink::new();
  let sink = b.add(observed.clone());
  let second_sink = b.add(GraphSeqSink::new());
  let stage = b.add(Broadcast::new(2, false).unwrap());
  let source = b.add(GraphVecSource::new([1, 2, 3]));
  assert_eq!(b.to(sink).from_fan_out(&stage).unwrap(), stage.out(0));
  assert_eq!(b.to(second_sink).from_fan_out(&stage).unwrap(), stage.out(1));
  b.from(source).to(stage.inlet()).unwrap();
  execute(b, &observed);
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
  assert_eq!(format!("{error:?}"), "NoFreePort");
}
