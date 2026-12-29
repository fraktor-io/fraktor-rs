// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowAppendSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  materializer::StreamMaterializer,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::TestSubscriber;

use crate::stream_system::StreamSystem;

/// `River.elements` (`FlowAppendSpec.scala:53`).
fn elements() -> Vec<i32> {
  (1..=10).collect()
}

/// `River.otherFlow` (`FlowAppendSpec.scala:54`).
fn other_flow() -> Flow<i32, String, NotUsed> {
  Flow::from_function(|element: i32| element.to_string())
}

/// `Flow[Int]`.
fn identity() -> Flow<i32, i32, NotUsed> {
  Flow::from_function(|element| element)
}

/// `River.riverOf` (`FlowAppendSpec.scala:56-68`).
fn river_of(flow_constructor: impl FnOnce(Arc<TestSubscriber<String>>, &StreamMaterializer)) {
  let mat = StreamSystem::start();
  let subscriber = TestSubscriber::manual_probe();

  flow_constructor(subscriber.clone(), &mat);

  let subscription = subscriber.expect_subscription();
  subscription.request(10).expect("request");
  for element in elements() {
    subscriber.expect_next(element.to_string());
  }
  subscription.request(1).expect("request");
  subscriber.expect_complete();
}

/// Flow should: append Flow (`FlowAppendSpec.scala:28-31`).
#[test]
fn flow_append_flow() {
  river_of(|subscriber, mat| {
    let flow = identity().via(other_flow());
    Source::from_vec(elements()).via(flow).to(Sink::from_subscriber(subscriber)).run(mat).expect("the stream runs");
  });
}

/// Flow should: append Sink (`FlowAppendSpec.scala:33-36`).
#[test]
fn flow_append_sink() {
  river_of(|subscriber, mat| {
    let sink = identity().to_mat(other_flow().to_mat(Sink::from_subscriber(subscriber), Keep::left), Keep::left);
    Source::from_vec(elements()).to(sink).run(mat).expect("the stream runs");
  });
}

/// Source should: append Flow (`FlowAppendSpec.scala:40-42`).
#[test]
fn source_append_flow() {
  river_of(|subscriber, mat| {
    let source = Source::from_vec(elements()).via(other_flow());
    source.to(Sink::from_subscriber(subscriber)).run(mat).expect("the stream runs");
  });
}

/// Source should: append Sink (`FlowAppendSpec.scala:44-46`).
#[test]
fn source_append_sink() {
  river_of(|subscriber, mat| {
    let sink = other_flow().to_mat(Sink::from_subscriber(subscriber), Keep::left);
    Source::from_vec(elements()).to(sink).run(mat).expect("the stream runs");
  });
}
