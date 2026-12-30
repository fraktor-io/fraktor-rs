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

//! Port of `stream-tests/.../scaladsl/GraphZipNSpec.scala` (Pekko v2.0.0) with the `commonTests` of
//! `BaseTwoStreamsSetup`.

extern crate fraktor_actor;

use std::{sync::Arc, time::Duration};

use fraktor_stream_kernel::kernel::{
  dsl::Source,
  graph_ops::{zip_unzip::ZipN, GraphDsl},
  shape::{Inlet, Outlet, UniformFanInShape},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSubscriber};

use super::{
  junction_streams::{connect_probe, connect_publisher, connect_source, expect_cancellation, run_closed},
  stream_system::StreamSystem,
  two_streams::{completed, materializer, soon_to_complete, TwoStreams},
};

/// `b.add(ZipN[Int](2))`.
fn add_zip_n(b: &mut GraphDsl) -> UniformFanInShape<i32, Vec<i32>> {
  b.add(ZipN::new(2).expect("two inputs"))
}

/// `fixture` (`GraphZipNSpec.scala:28-34`).
fn fixture(b: &mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<Vec<i32>>) {
  let zip_n = add_zip_n(b);
  (zip_n.in_port(0), zip_n.in_port(1), zip_n.outlet())
}

/// `in assertAllStagesStopped { ... }`.
fn assert_all_stages_stopped(block: impl FnOnce(&TwoStreams<Vec<i32>>)) {
  TwoStreams::assert_all_stages_stopped(fixture, block);
}

struct ProbedZipN {
  upstream1: Arc<TestPublisher<i32>>,
  upstream2: Arc<TestPublisher<i32>>,
  downstream: Arc<TestSubscriber<Vec<i32>>>,
}

impl ProbedZipN {
  fn run(mat: &StreamSystem) -> Self {
    let probed = Self {
      upstream1: TestPublisher::probe(),
      upstream2: TestPublisher::probe(),
      downstream: TestSubscriber::probe(),
    };
    let mut b = GraphDsl::new();
    let zip_n = add_zip_n(&mut b);
    connect_publisher(&mut b, probed.upstream1.clone(), zip_n.in_port(0));
    connect_publisher(&mut b, probed.upstream2.clone(), zip_n.in_port(1));
    connect_probe(&mut b, zip_n.outlet(), &probed.downstream);
    run_closed(b, mat);
    probed
  }
}

#[test]
fn work_in_the_happy_case() {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let probe = TestSubscriber::manual_probe();
    let mut b = GraphDsl::new();
    let zip_n = add_zip_n(&mut b);
    connect_source(&mut b, &Source::from_vec((1..=4).collect()), zip_n.in_port(0));
    connect_source(&mut b, &Source::from_vec((2..=5).collect()), zip_n.in_port(1));
    connect_probe(&mut b, zip_n.outlet(), &probe);
    run_closed(b, &mat);

    let subscription = probe.expect_subscription();
    subscription.request(2).expect("request");
    probe.expect_next(vec![1, 2]);
    probe.expect_next(vec![2, 3]);
    subscription.request(1).expect("request");
    probe.expect_next(vec![3, 4]);
    subscription.request(1).expect("request");
    probe.expect_next(vec![4, 5]);
    probe.expect_complete();
  });
}

#[test]
fn complete_if_one_side_is_available_but_other_already_completed() {
  let mat = materializer();
  let ProbedZipN { upstream1, upstream2, downstream } = ProbedZipN::run(&mat);

  upstream1.send_next(1);
  upstream1.send_next(2);
  upstream2.send_next(2);
  upstream2.send_complete();

  downstream.request(1).expect_next(vec![1, 2]);
  downstream.expect_complete();
  expect_cancellation(&upstream1);
}

#[test]
fn complete_even_if_no_pending_demand() {
  let mat = materializer();
  let ProbedZipN { upstream1, upstream2, downstream } = ProbedZipN::run(&mat);

  downstream.request(1);

  upstream1.send_next(1);
  upstream2.send_next(2);
  downstream.expect_next(vec![1, 2]);

  upstream2.send_complete();
  downstream.expect_complete();
  expect_cancellation(&upstream1);
}

#[test]
fn complete_if_both_sides_complete_before_requested_with_elements_pending() {
  let mat = materializer();
  let ProbedZipN { upstream1, upstream2, downstream } = ProbedZipN::run(&mat);

  upstream1.send_next(1);
  upstream2.send_next(2);

  upstream1.send_complete();
  upstream2.send_complete();

  downstream.request(1).expect_next(vec![1, 2]);
  downstream.expect_complete();
}

#[test]
fn complete_if_one_side_complete_before_requested_with_elements_pending() {
  let mat = materializer();
  let ProbedZipN { upstream1, upstream2, downstream } = ProbedZipN::run(&mat);

  upstream1.send_next(1);
  upstream1.send_next(2);
  upstream2.send_next(2);

  upstream1.send_complete();
  upstream2.send_complete();

  downstream.request(1).expect_next(vec![1, 2]);
  downstream.expect_complete();
}

#[test]
fn complete_if_one_side_complete_before_requested_with_elements_pending_2() {
  let mat = materializer();
  let ProbedZipN { upstream1, upstream2, downstream } = ProbedZipN::run(&mat);

  let subscription = downstream.expect_subscription();

  upstream1.send_next(1);
  upstream1.send_complete();
  // The probe dilates the wait itself.
  assert!(downstream.receive_within(Duration::from_millis(500)).is_empty());

  upstream2.send_next(2);
  upstream2.send_complete();
  subscription.request(1).expect("request");
  downstream.expect_next(vec![1, 2]);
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
