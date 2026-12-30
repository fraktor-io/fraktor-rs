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

//! Port of `stream-tests/.../scaladsl/GraphZipSpec.scala` (Pekko v2.0.0) with the `commonTests` of
//! `BaseTwoStreamsSetup`.

extern crate fraktor_actor;

use std::{sync::Arc, time::Duration};

use fraktor_stream_kernel::kernel::{
  dsl::{RunnableGraph, Sink, Source},
  graph_ops::{zip_unzip::Zip, GraphDsl},
  shape::{Inlet, Outlet},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSubscriber};

use super::{
  junction_streams::{connect_probe, connect_publisher, connect_source, expect_cancellation, run_closed},
  stage_blueprint::await_some,
  stream_system::StreamSystem,
  two_streams::{completed, materializer, soon_to_complete, TwoStreams},
};

struct ProbedZip {
  upstream1: Arc<TestPublisher<i32>>,
  upstream2: Arc<TestPublisher<&'static str>>,
  downstream: Arc<TestSubscriber<(i32, &'static str)>>,
}

impl ProbedZip {
  fn run(mat: &StreamSystem) -> Self {
    let probed = Self {
      upstream1: TestPublisher::probe(),
      upstream2: TestPublisher::probe(),
      downstream: TestSubscriber::probe(),
    };
    let mut b = GraphDsl::new();
    let zip = b.add(Zip::<i32, &'static str>::new());
    connect_publisher(&mut b, probed.upstream1.clone(), zip.in0());
    connect_publisher(&mut b, probed.upstream2.clone(), zip.in1());
    connect_probe(&mut b, zip.out(), &probed.downstream);
    run_closed(b, mat);
    probed
  }
}

/// `fixture` (`GraphZipSpec.scala:29-35`).
fn fixture(b: &mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<(i32, i32)>) {
  let zip = b.add(Zip::new());
  (zip.in0(), zip.in1(), zip.out())
}

/// `in assertAllStagesStopped { ... }`.
fn assert_all_stages_stopped(block: impl FnOnce(&TwoStreams<(i32, i32)>)) {
  TwoStreams::assert_all_stages_stopped(fixture, block);
}

#[test]
fn work_in_the_happy_case() {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let probe = TestSubscriber::manual_probe();
    let mut b = GraphDsl::new();
    let zip = b.add(Zip::<i32, &'static str>::new());
    connect_source(&mut b, &Source::from_vec((1..=4).collect()), zip.in0());
    connect_source(&mut b, &Source::from_vec(vec!["A", "B", "C", "D", "E", "F"]), zip.in1());
    connect_probe(&mut b, zip.out(), &probe);
    run_closed(b, &mat);

    let subscription = probe.expect_subscription();
    subscription.request(2).expect("request");
    probe.expect_next((1, "A"));
    probe.expect_next((2, "B"));
    subscription.request(1).expect("request");
    probe.expect_next((3, "C"));
    subscription.request(1).expect("request");
    probe.expect_next((4, "D"));
    probe.expect_complete();
  });
}

#[test]
fn complete_if_one_side_is_available_but_other_already_completed() {
  let mat = materializer();
  let upstream1 = TestPublisher::probe();
  let upstream2 = TestPublisher::probe();
  let mut b = GraphDsl::new();
  let zip = b.add(Zip::<i32, &'static str>::new());
  connect_publisher(&mut b, upstream1.clone(), zip.in0());
  connect_publisher(&mut b, upstream2.clone(), zip.in1());
  let (ignore, completed) = Sink::ignore().graph().add_to(&mut b).expect("the sink joins the graph");
  b.connect(zip.out(), ignore).expect("the outlet is free");
  let graph = RunnableGraph::from_graph(b.build(completed).expect("the graph is closed"));
  let completed = graph.run(&mat).expect("the stream runs");

  upstream1.send_next(1);
  upstream1.send_next(2);
  upstream2.send_next("A");
  upstream2.send_complete();

  await_some("the end of the stream", || completed.is_completed().then_some(()));
  expect_cancellation(&upstream1);
}

#[test]
fn complete_even_if_no_pending_demand() {
  let mat = materializer();
  let ProbedZip { upstream1, upstream2, downstream } = ProbedZip::run(&mat);

  downstream.request(1);

  upstream1.send_next(1);
  upstream2.send_next("A");
  downstream.expect_next((1, "A"));

  upstream2.send_complete();
  downstream.expect_complete();
  expect_cancellation(&upstream1);
}

#[test]
fn complete_if_both_sides_complete_before_requested_with_elements_pending() {
  let mat = materializer();
  let ProbedZip { upstream1, upstream2, downstream } = ProbedZip::run(&mat);

  upstream1.send_next(1);
  upstream2.send_next("A");

  upstream1.send_complete();
  upstream2.send_complete();

  downstream.request(1).expect_next((1, "A"));
  downstream.expect_complete();
}

#[test]
fn complete_if_one_side_complete_before_requested_with_elements_pending() {
  let mat = materializer();
  let ProbedZip { upstream1, upstream2, downstream } = ProbedZip::run(&mat);

  upstream1.send_next(1);
  upstream1.send_next(2);
  upstream2.send_next("A");

  upstream1.send_complete();
  upstream2.send_complete();

  downstream.request(1).expect_next((1, "A"));
  downstream.expect_complete();
}

#[test]
fn complete_if_one_side_complete_before_requested_with_elements_pending_2() {
  let mat = materializer();
  let ProbedZip { upstream1, upstream2, downstream } = ProbedZip::run(&mat);

  let subscription = downstream.expect_subscription();

  upstream1.send_next(1);
  upstream1.send_complete();
  assert!(downstream.receive_within(Duration::from_millis(500)).is_empty());

  upstream2.send_next("A");
  upstream2.send_complete();
  subscription.request(1).expect("request");
  downstream.expect_next((1, "A"));
  downstream.expect_complete();
}

#[test]
fn work_with_two_immediately_completed_publishers() {
  assert_all_stages_stopped(|s| s.expect_complete(completed(), completed()));
}

#[test]
fn work_with_two_delayed_completed_publishers() {
  assert_all_stages_stopped(|s| s.expect_complete(soon_to_complete(), soon_to_complete()));
}

#[test]
fn work_with_one_immediately_completed_and_one_delayed_completed_publisher() {
  assert_all_stages_stopped(|s| s.expect_complete(completed(), soon_to_complete()));
}

#[test]
fn work_with_two_immediately_failed_publishers() {
  assert_all_stages_stopped(|s| s.expect_error(s.failed(), s.failed()));
}

#[test]
fn work_with_two_delayed_failed_publishers() {
  assert_all_stages_stopped(|s| s.expect_error(s.soon_to_fail(), s.soon_to_fail()));
}

#[test]
fn work_with_one_immediately_failed_and_one_delayed_failed_publisher_case_1() {
  assert_all_stages_stopped(|s| s.expect_error(s.soon_to_fail(), s.failed()));
}

#[test]
fn work_with_one_immediately_failed_and_one_delayed_failed_publisher_case_2() {
  assert_all_stages_stopped(|s| s.expect_error(s.failed(), s.soon_to_fail()));
}

#[test]
fn work_with_one_immediately_completed_and_one_nonempty_publisher() {
  assert_all_stages_stopped(|s| {
    s.expect_complete(completed(), s.one_to_four());
    s.expect_complete(s.one_to_four(), completed());
  });
}

#[test]
fn work_with_one_delayed_completed_and_one_nonempty_publisher() {
  assert_all_stages_stopped(|s| {
    s.expect_complete(soon_to_complete(), s.one_to_four());
    s.expect_complete(s.one_to_four(), soon_to_complete());
  });
}

#[test]
fn work_with_one_immediately_failed_and_one_nonempty_publisher() {
  assert_all_stages_stopped(|s| {
    s.expect_error(s.failed(), s.one_to_four());
    s.expect_error(s.one_to_four(), s.failed());
  });
}

#[test]
fn work_with_one_delayed_failed_and_one_nonempty_publisher() {
  assert_all_stages_stopped(|s| {
    s.expect_error(s.soon_to_fail(), s.one_to_four());
    s.expect_error(s.one_to_four(), s.soon_to_fail());
  });
}
