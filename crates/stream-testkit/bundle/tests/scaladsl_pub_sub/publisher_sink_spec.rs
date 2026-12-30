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

//! Port of `stream-tests/.../scaladsl/PublisherSinkSpec.scala`.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, RunnableGraph, Sink, Source},
  graph_ops::{junction::Broadcast, GraphDsl},
  operators::MapStage,
  traversal::Keep,
};

use super::{elements_through_subscriber_and_publisher, run_sum_in_materialized_value, sum};
use crate::{stage_blueprint::await_result, stream_system::StreamSystem};

/// `PublisherSinkSpec.scala:27-49`.
#[test]
fn be_unique_when_created_twice() {
  let mat = StreamSystem::start();
  let mut b = GraphDsl::new();
  let (p1, pub1) = Sink::<i32, _>::as_publisher(false).graph().add_to(&mut b).expect("p1");
  let (p2, pub2) = Sink::<i32, _>::as_publisher(false).graph().add_to(&mut b).expect("p2");
  let bcast = b.add(Broadcast::<i32>::new(2, false).expect("two outputs"));
  let (source, _) = Source::from_vec((0..=5).collect()).graph().add_to(&mut b).expect("source");
  let (doubled, _) = Flow::from_function(|element: i32| element * 2).graph().add_to(&mut b).expect("map");
  b.connect(source, bcast.inlet()).expect("source to bcast");
  b.connect(bcast.outlets()[0], doubled.inlet()).expect("bcast to map");
  b.connect(doubled.outlet(), p1).expect("map to p1");
  b.connect(bcast.outlets()[1], p2).expect("bcast to p2");
  let both = b.combine(pub1, pub2, Keep::both).expect("both publishers");
  let (pub1, pub2) =
    RunnableGraph::from_graph(b.build(both).expect("closed graph")).run(&mat).expect("the stream runs");

  let run_sum = |publisher| {
    let identity = MapStage::new(|element: i32| element);
    Source::from_publisher(publisher).via_stage(identity).run_with(&sum(), &mat).expect("the stream runs")
  };
  let f1 = run_sum(pub1);
  let f2 = run_sum(pub2);

  assert_eq!(await_result(&f1), 30);
  assert_eq!(await_result(&f2), 15);
}

/// `PublisherSinkSpec.scala:51-55`.
#[test]
fn work_with_subscriber_source() {
  let mat = StreamSystem::start();
  assert_eq!(elements_through_subscriber_and_publisher(&mat), (1..=100).collect::<Vec<_>>());
}

/// `PublisherSinkSpec.scala:57-62`.
#[test]
fn be_able_to_use_publisher_in_materialized_value_transformation() {
  let mat = StreamSystem::start();
  assert_eq!(await_result(&run_sum_in_materialized_value(&mat)), 6);
}
