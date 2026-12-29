// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowZipAllSpec.scala` (Pekko v2.0.0).
//!
//! The original overrides `setup` but never calls `commonTests()`, so it has these three cases only.

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::Subscription,
  dsl::{Flow, Sink, Source},
  graph_ops::{zip_unzip::ZipAll, GraphFlow},
  shape::FlowShape,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSubscriber};

use crate::stream_system::StreamSystem;

type Pair = (i32, &'static str);

/// `Flow[Int].zipAll(that, thisElem, thatElem)` (`Flow.scala:3235-3260`).
fn zip_all(that: Source<&'static str>, this_elem: i32, that_elem: &'static str) -> Flow<i32, Pair, NotUsed> {
  Flow::from_graph(GraphFlow::new(move |builder| {
    let zip = builder.add(ZipAll::new(this_elem, that_elem));
    let (outlet, value) = that.graph().add_to(builder)?;
    builder.discard(value)?;
    builder.connect(outlet, zip.in1())?;
    Ok((FlowShape::new(zip.in0(), zip.out()), builder.not_used()))
  }))
}

/// Zips `1 to last` with the six letters, and checks that no stage is left after `expectations`
/// (`assertAllStagesStopped`).
fn zip_letters_with(last: i32, expectations: impl FnOnce(&TestSubscriber<Pair>, &dyn Subscription)) {
  // `BaseTwoStreamsSetup.scala:26-29` sets both sizes of the input buffer to 2.
  let mat = StreamSystem::with_attributes(Attributes::input_buffer(2, 2).expect("a valid input buffer"));
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let probe: Arc<TestSubscriber<Pair>> = TestSubscriber::manual_probe();
    let letters = Source::from_vec(vec!["A", "B", "C", "D", "E", "F"]);
    Source::from_vec((1..=last).collect())
      .via(zip_all(letters, -1, "MISSING"))
      .run_with(&Sink::from_subscriber(probe.clone()), &mat)
      .expect("the stream runs");
    let subscription = probe.expect_subscription();
    expectations(&probe, &*subscription);
  });
}

/// The first four pairs, which all three cases share (`FlowZipAllSpec.scala:39-46,63-70,91-98`).
fn expect_first_four(probe: &TestSubscriber<Pair>, subscription: &dyn Subscription) {
  subscription.request(2).expect("request");
  probe.expect_next((1, "A"));
  probe.expect_next((2, "B"));

  subscription.request(1).expect("request");
  probe.expect_next((3, "C"));
  subscription.request(1).expect("request");
  probe.expect_next((4, "D"));
}

/// A zipAll for Flow must: work for shorter left side (`FlowZipAllSpec.scala:32-54`).
#[test]
fn work_for_shorter_left_side() {
  zip_letters_with(4, |probe, subscription| {
    expect_first_four(probe, subscription);

    subscription.request(2).expect("request");
    probe.expect_next((-1, "E"));
    probe.expect_next((-1, "F"));

    subscription.request(1).expect("request");
    probe.expect_complete();
  });
}

/// A zipAll for Flow must: work for shorter right side (`FlowZipAllSpec.scala:56-82`).
#[test]
fn work_for_shorter_right_side() {
  zip_letters_with(8, |probe, subscription| {
    expect_first_four(probe, subscription);

    subscription.request(2).expect("request");
    probe.expect_next((5, "E"));
    probe.expect_next((6, "F"));

    subscription.request(2).expect("request");
    probe.expect_next((7, "MISSING"));
    probe.expect_next((8, "MISSING"));

    subscription.request(1).expect("request");
    probe.expect_complete();
  });
}

/// A zipAll for Flow must: work for equal lengths (`FlowZipAllSpec.scala:84-106`).
#[test]
fn work_for_equal_lengths() {
  zip_letters_with(6, |probe, subscription| {
    expect_first_four(probe, subscription);

    subscription.request(2).expect("request");
    probe.expect_next((5, "E"));
    probe.expect_next((6, "F"));

    subscription.request(1).expect("request");
    probe.expect_complete();
  });
}
