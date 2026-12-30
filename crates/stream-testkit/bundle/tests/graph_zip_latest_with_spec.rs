// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/GraphZipLatestWithSpec.scala` (Pekko v2.0.0) with the `commonTests` of
//! `BaseTwoStreamsSetup`.
//!
//! The spec overrides `setup` with `Source.zipLatestWith` (`GraphZipLatestWithSpec.scala:36-47`), so its
//! `fixture` is never used and is not ported.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
  sync::mpsc::{channel, TryRecvError},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::logging, event::EventClass};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{zip_unzip::latest_with::ZipLatestWith, GraphDsl},
  operators::MapStage,
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSubscriber};

use super::{
  junction_streams::{connect_probe, connect_publisher, connect_source, run_closed},
  stage_blueprint::{concat, InitialDelay},
  stream_test_kit_spec::dilated,
  two_streams::{completed, materializer, soon_to_complete, TwoStreams},
};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// `ZipLatestWith.apply(zipper)` completes eagerly (`ZipLatestWithApply.scala.template:29-30`).
const EAGER_COMPLETE: bool = true;

/// `java.lang.ArithmeticException`.
#[derive(Debug, PartialEq, Eq)]
struct ArithmeticError;

impl Display for ArithmeticError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("/ by zero")
  }
}

impl Error for ArithmeticError {}

/// `(_: Int) + (_: Int)`.
fn sum(eager_complete: bool) -> ZipLatestWith<(i32, i32), i32> {
  ZipLatestWith::new(|(left, right)| left + right, eager_complete)
}

/// `elements.concat(Source.single(last).initialDelay(1.day))`: a source that does not complete.
fn never_ending(elements: Vec<i32>, last: i32) -> Source<i32> {
  Source::from_vec(elements).via(concat(Source::single(last).via_stage(InitialDelay::new(dilated(DAY)))))
}

/// `setup(p1, p2)` (`GraphZipLatestWithSpec.scala:36-47`).
fn zip_latest_sum(left: Source<i32>, right: Source<i32>) -> Source<i32> {
  left.zip_latest_with(right, true, |left, right| left + right)
}

/// `in assertAllStagesStopped { ... }`.
fn assert_all_stages_stopped(block: impl FnOnce(&TwoStreams<i32>)) {
  TwoStreams::assert_all_combined_stages_stopped(zip_latest_sum, block);
}

/// `GraphZipLatestWithSpec.scala:52-86`.
#[test]
fn work_in_the_happy_case() {
  let mat = materializer();
  let (upstream, downstream) = (TestPublisher::manual_probe(), TestSubscriber::manual_probe());
  let mut b = GraphDsl::new();
  let zip_latest = b.add(sum(EAGER_COMPLETE));
  let (in0, in1) = zip_latest.inlets();
  connect_source(&mut b, &never_ending(vec![1, 2], 3), in0);
  connect_publisher(&mut b, upstream.clone(), in1);
  connect_probe(&mut b, zip_latest.out(), &downstream);
  run_closed(b, &mat);

  upstream.expect_subscription();
  let subscription = downstream.expect_subscription();

  upstream.send_next(10);
  subscription.request(2).expect("request");
  downstream.expect_next(11);
  downstream.expect_next(12);

  upstream.send_next(20);
  subscription.request(1).expect("request");
  downstream.expect_next(22);

  upstream.send_next(30);
  subscription.request(1).expect("request");
  downstream.expect_next(32);

  upstream.send_complete();

  downstream.expect_complete();
}

/// `GraphZipLatestWithSpec.scala:88-119`. The zipper returns the exception that Scala throws.
#[test]
fn work_in_the_sad_case() {
  let mut mat = materializer();
  let (log, errors) = channel();
  let listener = mat.actors().function_ref("errors", move |_, message| {
    if let Some(error) = message.downcast_ref::<logging::Error>() {
      let is_arithmetic = error.with_cause_ref(|cause: &StreamError| cause.downcast_ref::<ArithmeticError>().is_some());
      log.send(is_arithmetic.ok().flatten()).expect("the test listens");
    }
  });
  mat.actors().event_stream().subscribe(Some(listener), EventClass::of::<logging::Error>());
  let probe = TestSubscriber::manual_probe();
  let mut b = GraphDsl::new();
  let divide = |(dividend, divisor): (i32, i32)| dividend.checked_div(divisor).ok_or(ArithmeticError);
  let zip = b.add(ZipLatestWith::try_new(divide, EAGER_COMPLETE));
  let (in0, in1) = zip.inlets();
  connect_source(&mut b, &never_ending(vec![1], 2), in0);
  connect_source(&mut b, &Source::from_vec((-2..=2).collect()), in1);
  connect_probe(&mut b, zip.out(), &probe);
  run_closed(b, &mat);

  let subscription = probe.expect_subscription();

  subscription.request(2).expect("request");
  probe.expect_next(1 / -2);
  probe.expect_next(1 / -1);

  subscription.request(2).expect("request");
  assert_eq!(errors.recv_timeout(dilated(Duration::from_secs(3))), Ok(Some(true)), "the error of the zipper is logged");
  let error = probe.expect_error();
  assert_eq!(error.downcast_ref(), Some(&ArithmeticError));
  assert_eq!(error.to_string(), "/ by zero");
  assert!(probe.receive_within(Duration::from_millis(200)).is_empty());
  assert_eq!(errors.try_recv(), Err(TryRecvError::Empty), "only one error is logged");
}

/// `GraphZipLatestWithSpec.scala:121-160`.
#[test]
fn work_in_the_non_eager_version() {
  let mat = materializer();
  let (upstream, upstream2) = (TestPublisher::manual_probe(), TestPublisher::manual_probe());
  let downstream = TestSubscriber::manual_probe();
  let mut b = GraphDsl::new();
  let zip_latest = b.add(sum(false));
  let (in0, in1) = zip_latest.inlets();
  connect_publisher(&mut b, upstream.clone(), in0);
  connect_publisher(&mut b, upstream2.clone(), in1);
  connect_probe(&mut b, zip_latest.out(), &downstream);
  run_closed(b, &mat);

  upstream.expect_subscription();
  upstream2.expect_subscription();
  let subscription = downstream.expect_subscription();

  upstream.send_next(10);
  upstream2.send_next(1);
  upstream2.send_next(2);

  subscription.request(2).expect("request");
  downstream.expect_next(11);
  downstream.expect_next(12);
  upstream2.send_complete();

  upstream.send_next(20);
  subscription.request(1).expect("request");
  downstream.expect_next(22);

  upstream.send_next(30);
  subscription.request(1).expect("request");
  downstream.expect_next(32);

  upstream.send_complete();

  downstream.expect_complete();
}

/// `GraphZipLatestWithSpec.scala:162-185`.
#[test]
fn work_in_the_eager_version() {
  let mat = materializer();
  let (upstream, downstream) = (TestPublisher::manual_probe(), TestSubscriber::manual_probe());
  let mut b = GraphDsl::new();
  let zip_latest = b.add(sum(true));
  let (in0, in1) = zip_latest.inlets();
  connect_source(&mut b, &Source::from_vec(vec![1, 2]), in0);
  connect_publisher(&mut b, upstream.clone(), in1);
  connect_probe(&mut b, zip_latest.out(), &downstream);
  run_closed(b, &mat);

  upstream.expect_subscription();
  let subscription = downstream.expect_subscription();

  upstream.send_next(10);
  subscription.request(2).expect("request");
  downstream.expect_next(11);
  downstream.expect_next(12);

  downstream.expect_complete();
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

/// `GraphZipLatestWithSpec.scala:189-195`.
#[test]
fn work_with_one_immediately_completed_and_one_nonempty_publisher() {
  let s = TwoStreams::combining(zip_latest_sum);
  s.expect_complete(completed(), s.one_to_four());
  s.expect_complete(s.one_to_four(), completed());
}

/// `GraphZipLatestWithSpec.scala:197-205`.
#[test]
fn work_with_one_delayed_completed_and_one_nonempty_publisher() {
  let s = TwoStreams::combining(zip_latest_sum);
  s.expect_complete(soon_to_complete(), s.one_to_four());
  s.expect_complete(s.one_to_four(), soon_to_complete());
}

/// `GraphZipLatestWithSpec.scala:207-213`.
#[test]
fn work_with_one_immediately_failed_and_one_nonempty_publisher() {
  let s = TwoStreams::combining(zip_latest_sum);
  s.expect_error(s.failed(), s.one_to_four());
  s.expect_error(s.one_to_four(), s.failed());
}

/// `GraphZipLatestWithSpec.scala:215-221`.
#[test]
fn work_with_one_delayed_failed_and_one_nonempty_publisher() {
  let s = TwoStreams::combining(zip_latest_sum);
  s.expect_error(s.soon_to_fail(), s.one_to_four());
  s.expect_error(s.one_to_four(), s.soon_to_fail());
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Person {
  name: String,
  surname: String,
  int: i32,
}

impl Person {
  /// `Person.apply _`, as a function of the tuple that the junction gives.
  fn apply((name, surname, int): (String, String, i32)) -> Self {
    Self { name, surname, int }
  }
}

/// `GraphZipLatestWithSpec.scala:223-250`.
#[test]
fn zip_latest_with_an_eta_expanded_person_apply_3_inputs() {
  let mat = materializer();
  let (upstream, downstream) = (TestPublisher::manual_probe(), TestSubscriber::manual_probe());
  let mut b = GraphDsl::new();
  let zip = b.add(ZipLatestWith::new(Person::apply, EAGER_COMPLETE));
  let (in0, in1, in2) = zip.inlets();
  connect_source(&mut b, &Source::single("Caplin".to_owned()), in0);
  connect_source(&mut b, &Source::single("Capybara".to_owned()), in1);
  connect_source(&mut b, &Source::from_publisher(upstream.clone()).take(1), in2);
  connect_probe(&mut b, zip.out(), &downstream);
  run_closed(b, &mat);

  let subscription = downstream.expect_subscription();
  upstream.expect_subscription();

  subscription.request(1).expect("request");
  upstream.send_next(3);
  downstream.expect_next(Person { name: "Caplin".to_owned(), surname: "Capybara".to_owned(), int: 3 });
  downstream.expect_complete();
}

/// Wires the ports of a junction in order, each from its own source.
macro_rules! connect_in_order {
  ($b:expr, $inlets:expr, [$($source:expr => $port:tt),+ $(,)?]) => {
    $(connect_source($b, &$source, $inlets.$port);)+
  };
}

/// `_.toString`.
fn to_text() -> MapStage<i32, String> {
  MapStage::new(|number: i32| number.to_string())
}

/// `sum22`: the odd inputs are numbers and the even ones are texts.
type Numbers = (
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

fn sum22(elements: Numbers) -> String {
  let (v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22) = elements;
  format!("{v1}{v2}{v3}{v4}{v5}{v6}{v7}{v8}{v9}{v10}{v11}{v12}{v13}{v14}{v15}{v16}{v17}{v18}{v19}{v20}{v21}{v22}")
}

/// `GraphZipLatestWithSpec.scala:252-324`.
#[test]
fn work_with_up_to_22_inputs() {
  let mat = materializer();
  let (upstream, downstream) = (TestPublisher::manual_probe(), TestSubscriber::manual_probe());
  let mut b = GraphDsl::new();
  let zip = b.add(ZipLatestWith::new(sum22, EAGER_COMPLETE));
  let inlets = zip.inlets();
  connect_in_order!(&mut b, inlets, [
    Source::single(1) => 0,
    Source::single(2).via_stage(to_text()) => 1,
    Source::single(3) => 2,
    Source::single(4).via_stage(to_text()) => 3,
    Source::single(5) => 4,
    Source::single(6).via_stage(to_text()) => 5,
    Source::single(7) => 6,
    Source::single(8).via_stage(to_text()) => 7,
    Source::single(9) => 8,
    Source::single(10).via_stage(to_text()) => 9,
    Source::single(11) => 10,
    Source::single(12).via_stage(to_text()) => 11,
    Source::single(13) => 12,
    Source::single(14).via_stage(to_text()) => 13,
    Source::single(15) => 14,
    Source::single(16).via_stage(to_text()) => 15,
    Source::single(17) => 16,
    Source::single(18).via_stage(to_text()) => 17,
    Source::single(19) => 18,
    Source::single(20).via_stage(to_text()) => 19,
    Source::single(21) => 20,
    Source::from_publisher(upstream.clone()).via_stage(to_text()) => 21,
  ]);
  connect_probe(&mut b, zip.out(), &downstream);
  run_closed(b, &mat);

  let subscription = downstream.expect_subscription();
  upstream.expect_subscription();

  subscription.request(1).expect("request");
  upstream.send_next(22);
  upstream.send_complete();
  downstream.expect_next((1..=22).map(|number| number.to_string()).collect::<String>());
  downstream.expect_complete();
}

/// `zipLatestWithMat` (`Flow.scala:4239-4254`). The spec of Pekko does not run it.
#[test]
fn combine_the_materialized_values_with_zip_latest_with_mat() {
  let mat = materializer();
  let that = || Source::single(2).map_materialized_value(|_| "that");
  let source = Source::single(1).map_materialized_value(|_| "source");
  let (sum, probe) = (|left: i32, right: i32| left + right, TestSubscriber::probe());
  let combined = source.clone().zip_latest_with_mat(that(), true, sum, Keep::both);
  let values = combined.to_mat(Sink::from_subscriber(probe.clone()), Keep::left).run(&mat).expect("the stream runs");
  assert_eq!(values, ("source", "that"));
  probe.request(1).expect_next(3);
  probe.expect_complete();

  let probe = TestSubscriber::probe();
  let flow = Flow::from_function(|number: i32| number * 10).map_materialized_value(|_| "flow");
  let combined = source.via_mat(flow.zip_latest_with_mat(that(), true, sum, Keep::both), Keep::right);
  let values = combined.to_mat(Sink::from_subscriber(probe.clone()), Keep::left).run(&mat).expect("the stream runs");
  assert_eq!(values, ("flow", "that"));
  probe.request(1).expect_next(12);
  probe.expect_complete();
}
