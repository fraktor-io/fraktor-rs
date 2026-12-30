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

//! Port of `stream-tests/.../scaladsl/FlowAlsoToAllSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  graph_ops::{junction::Broadcast, GraphFlow},
  shape::FlowShape,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::TestSubscriber;

use crate::stream_system::StreamSystem;

/// `StreamSpec("pekko.stream.materializer.initial-input-buffer-size = 2")` (`FlowAlsoToAllSpec.scala:20-22`).
/// The maximum stays at the 16 of `reference.conf:18`.
pub(super) fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid input buffer"))
}

/// `TestSink[Int]().preMaterialize()`.
pub(super) fn pre_materialized() -> (Arc<TestSubscriber<i32>>, Sink<i32, NotUsed>) {
  let probe = TestSubscriber::probe();
  let sink = Sink::from_subscriber(probe.clone());
  (probe, sink)
}

/// `source.alsoToAll(those: _*)`: an eagerly cancelling `Broadcast` whose first outlet goes on
/// (`Flow.scala:3980-3990`).
fn also_to_all(source: Source<i32>, those: Vec<Sink<i32, NotUsed>>) -> Source<i32> {
  if those.is_empty() {
    return source;
  }
  source.via(Flow::from_graph(GraphFlow::new(move |builder| {
    let broadcast = builder.add(Broadcast::<i32>::new(those.len() + 1, true).expect("at least two outlets"));
    for (index, that) in those.iter().enumerate() {
      let (inlet, value) = that.graph().add_to(builder)?;
      builder.discard(value)?;
      builder.connect(broadcast.outlets()[index + 1], inlet)?;
    }
    Ok((FlowShape::new(broadcast.inlet(), broadcast.outlets()[0]), builder.not_used()))
  })))
}

/// An also to all must: publish elements to all its downstream (`FlowAlsoToAllSpec.scala:25-36`).
#[test]
fn publish_elements_to_all_its_downstream() {
  let mat = stream_system();
  let (sub1, sink1) = pre_materialized();
  let (sub2, sink2) = pre_materialized();
  let (sub3, sink3) = pre_materialized();
  also_to_all(Source::single(1), vec![sink1, sink2]).run_with(&sink3, &mat).expect("the stream runs");
  sub1.expect_subscription().request(1).expect("request");
  sub2.expect_subscription().request(1).expect("request");
  sub3.expect_subscription().request(1).expect("request");
  sub1.expect_next(1).expect_complete();
  sub2.expect_next(1).expect_complete();
  sub3.expect_next(1).expect_complete();
}

/// An also to all must: publish elements to its only downstream (`FlowAlsoToAllSpec.scala:38-43`).
#[test]
fn publish_elements_to_its_only_downstream() {
  let mat = stream_system();
  let (sub1, sink1) = pre_materialized();
  also_to_all(Source::single(1), Vec::new()).run_with(&sink1, &mat).expect("the stream runs");
  sub1.expect_subscription().request(1).expect("request");
  sub1.expect_next(1).expect_complete();
}
