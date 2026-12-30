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

//! Port of `stream-tests/.../scaladsl/GraphZipWithSpec.scala` (Pekko v2.0.0) with the `commonTests` of
//! `BaseTwoStreamsSetup`.
//!
//! `StreamSpec` is not in the way here: `TwoStreamsSetup` extends `PekkoSpec`. The ported cases check all the
//! same that no stage is left.

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_stream_kernel::kernel::{
  dsl::Source,
  graph_ops::{zip_unzip::tuple_junction::ZipWith, GraphDsl},
  operators::MapStage,
  shape::{Inlet, Outlet},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSubscriber};

use super::{
  junction_streams::{connect_probe, connect_source, run_closed, ArithmeticError},
  two_streams::{completed, materializer, soon_to_complete, TwoStreams},
};

fn sum() -> ZipWith<(i32, i32), i32> {
  ZipWith::new(|(left, right)| left + right)
}

/// The fixture of `GraphZipWithSpec.scala:27-32`.
fn fixture(b: &mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<i32>) {
  let zip = b.add(sum());
  let (left, right) = zip.inlets();
  (left, right, zip.out())
}

/// `in assertAllStagesStopped { ... }`.
fn assert_all_stages_stopped(block: impl FnOnce(&TwoStreams<i32>)) {
  TwoStreams::assert_all_stages_stopped(fixture, block);
}

/// `GraphZipWithSpec.scala:36-63`.
#[test]
fn work_in_the_happy_case() {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let probe = TestSubscriber::manual_probe();
    let mut b = GraphDsl::new();
    let (left, right, out) = fixture(&mut b);
    connect_source(&mut b, &Source::from_vec(vec![1, 2, 3, 4]), left);
    connect_source(&mut b, &Source::from_vec(vec![10, 20, 30, 40]), right);
    connect_probe(&mut b, out, &probe);
    run_closed(b, &mat);

    let subscription = probe.expect_subscription();
    subscription.request(2).expect("request");
    probe.expect_next(11);
    probe.expect_next(22);
    subscription.request(1).expect("request");
    probe.expect_next(33);
    subscription.request(1).expect("request");
    probe.expect_next(44);
    probe.expect_complete();
  });
}

/// `GraphZipWithSpec.scala:65-93`.
#[test]
fn work_in_the_sad_case() {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let probe = TestSubscriber::manual_probe();
    let mut b = GraphDsl::new();
    let zip = b.add(ZipWith::try_new(|(dividend, divisor)| ArithmeticError::divide(dividend, divisor)));
    let (left, right) = zip.inlets();
    connect_source(&mut b, &Source::from_vec(vec![1, 2, 3, 4]), left);
    connect_source(&mut b, &Source::from_vec(vec![-2, -1, 0, 1, 2]), right);
    connect_probe(&mut b, zip.out(), &probe);
    run_closed(b, &mat);

    let subscription = probe.expect_subscription();
    subscription.request(2).expect("request");
    probe.expect_next(1 / -2);
    probe.expect_next(2 / -1);
    subscription.request(2).expect("request");
    ArithmeticError::assert_is(&probe.expect_error());
    assert!(probe.receive_within(Duration::from_millis(200)).is_empty());
  });
}

/// `BaseTwoStreamsSetup.scala:48-51`.
#[test]
fn work_with_two_immediately_completed_publishers() {
  assert_all_stages_stopped(|s| s.expect_complete(completed(), completed()));
}

/// `BaseTwoStreamsSetup.scala:53-56`.
#[test]
fn work_with_two_delayed_completed_publishers() {
  assert_all_stages_stopped(|s| s.expect_complete(soon_to_complete(), soon_to_complete()));
}

/// `BaseTwoStreamsSetup.scala:58-61`.
#[test]
fn work_with_one_immediately_completed_and_one_delayed_completed_publisher() {
  assert_all_stages_stopped(|s| s.expect_complete(completed(), soon_to_complete()));
}

/// `BaseTwoStreamsSetup.scala:63-66`.
#[test]
fn work_with_two_immediately_failed_publishers() {
  assert_all_stages_stopped(|s| s.expect_error(s.failed(), s.failed()));
}

/// `BaseTwoStreamsSetup.scala:68-71`.
#[test]
fn work_with_two_delayed_failed_publishers() {
  assert_all_stages_stopped(|s| s.expect_error(s.soon_to_fail(), s.soon_to_fail()));
}

/// `BaseTwoStreamsSetup.scala:75-78`.
#[test]
fn work_with_one_immediately_failed_and_one_delayed_failed_publisher_case_1() {
  assert_all_stages_stopped(|s| s.expect_error(s.soon_to_fail(), s.failed()));
}

/// `BaseTwoStreamsSetup.scala:80-83`.
#[test]
fn work_with_one_immediately_failed_and_one_delayed_failed_publisher_case_2() {
  assert_all_stages_stopped(|s| s.expect_error(s.failed(), s.soon_to_fail()));
}

/// `GraphZipWithSpec.scala:97-103`.
#[test]
fn work_with_one_immediately_completed_and_one_nonempty_publisher() {
  assert_all_stages_stopped(|s| {
    s.expect_complete(completed(), s.one_to_four());
    s.expect_complete(s.one_to_four(), completed());
  });
}

/// `GraphZipWithSpec.scala:105-111`.
#[test]
fn work_with_one_delayed_completed_and_one_nonempty_publisher() {
  assert_all_stages_stopped(|s| {
    s.expect_complete(soon_to_complete(), s.one_to_four());
    s.expect_complete(s.one_to_four(), soon_to_complete());
  });
}

/// `GraphZipWithSpec.scala:113-119`.
#[test]
fn work_with_one_immediately_failed_and_one_nonempty_publisher() {
  assert_all_stages_stopped(|s| {
    s.expect_error(s.failed(), s.one_to_four());
    s.expect_error(s.one_to_four(), s.failed());
  });
}

/// `GraphZipWithSpec.scala:121-127`.
#[test]
fn work_with_one_delayed_failed_and_one_nonempty_publisher() {
  assert_all_stages_stopped(|s| {
    s.expect_error(s.soon_to_fail(), s.one_to_four());
    s.expect_error(s.one_to_four(), s.soon_to_fail());
  });
}

#[derive(Debug, PartialEq)]
struct Person {
  name: &'static str,
  surname: &'static str,
  int: i32,
}

/// `GraphZipWithSpec.scala:129-154`.
#[test]
fn zip_with_a_eta_expanded_person_apply_3_inputs() {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let probe = TestSubscriber::manual_probe();
    let mut b = GraphDsl::new();
    let zip = b.add(ZipWith::new(|(name, surname, int)| Person { name, surname, int }));
    let (name, surname, int) = zip.inlets();
    connect_source(&mut b, &Source::single("Caplin"), name);
    connect_source(&mut b, &Source::single("Capybara"), surname);
    connect_source(&mut b, &Source::single(3), int);
    connect_probe(&mut b, zip.out(), &probe);
    run_closed(b, &mat);

    let subscription = probe.expect_subscription();
    subscription.request(5).expect("request");
    probe.expect_next(Person { name: "Caplin", surname: "Capybara", int: 3 });
    probe.expect_complete();
  });
}

/// Odd input ports are `Int`, even ones are `String`.
type Inputs22 = (
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
);

fn sum22(v: Inputs22) -> String {
  let ints = [v.0, v.2, v.4, v.6, v.8, v.10, v.12, v.14, v.16, v.18, v.20];
  let texts = [v.1, v.3, v.5, v.7, v.9, v.11, v.13, v.15, v.17, v.19, v.21];
  ints.iter().zip(texts).map(|(int, text)| format!("{int}{text}")).collect()
}

/// `GraphZipWithSpec.scala:156-222`.
#[test]
fn work_with_up_to_22_inputs() {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let probe = TestSubscriber::manual_probe();
    let mut b = GraphDsl::new();
    let zip = b.add(ZipWith::new(sum22));
    let i = zip.inlets();
    let ints = [i.0, i.2, i.4, i.6, i.8, i.10, i.12, i.14, i.16, i.18, i.20];
    let texts = [i.1, i.3, i.5, i.7, i.9, i.11, i.13, i.15, i.17, i.19, i.21];
    for (number, inlet) in (1..).step_by(2).zip(ints) {
      connect_source(&mut b, &Source::single(number), inlet);
    }
    for (number, inlet) in (2..).step_by(2).zip(texts) {
      connect_source(&mut b, &Source::single(number).via_stage(MapStage::new(|n: i32| n.to_string())), inlet);
    }
    connect_probe(&mut b, zip.out(), &probe);
    run_closed(b, &mat);

    let subscription = probe.expect_subscription();
    subscription.request(1).expect("request");
    probe.expect_next((1..=22).map(|n| n.to_string()).collect());
    probe.expect_complete();
  });
}
