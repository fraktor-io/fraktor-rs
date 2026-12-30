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

//! Port of `stream-tests/.../scaladsl/GraphZipWithNSpec.scala` (Pekko v2.0.0) with the
//! `commonTests` of `BaseTwoStreamsSetup`.
//!
//! `Source.zipWithN` for two or more sources is `Source.combine` with `ZipWithN`
//! (`Source.scala:900-909`), so the supervision cases wire that junction with
//! `DefaultAttributes.zipWithN`.

extern crate fraktor_actor;

use std::{error::Error, time::Duration};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::{zip_unzip::ZipWithN, GraphDsl, GraphFragment},
  shape::{Inlet, Outlet, UniformFanInShape},
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::TestSubscriber;

use super::{
  junction_streams::{connect_probe, connect_source, run_closed},
  stage_blueprint::{await_result, await_some},
  two_streams::{completed, materializer, soon_to_complete, TwoStreams},
};

/// `b.add(ZipWithN((_: Seq[Int]).sum)(inputs))`.
fn add_sum_zip_with_n(b: &mut GraphDsl, inputs: usize) -> UniformFanInShape<i32, i32> {
  b.add(ZipWithN::new(inputs, |row: Vec<i32>| row.into_iter().sum()).expect("valid input count"))
}

/// `fixture` (`GraphZipWithNSpec.scala:29-34`).
fn fixture(b: &mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<i32>) {
  let zip = add_sum_zip_with_n(b, 2);
  (zip.in_port(0), zip.in_port(1), zip.outlet())
}

/// `in assertAllStagesStopped { ... }`.
fn assert_all_stages_stopped(block: impl FnOnce(&TwoStreams<i32>)) {
  TwoStreams::assert_all_stages_stopped(fixture, block);
}

/// `Source.zipWithN(zipper)(sources)` for two or more sources (`Source.scala:900-909`).
fn zip_with_n_source(
  sources: Vec<Source<i32>>,
  zipper: impl Fn(Vec<i32>) -> i32 + Send + Sync + 'static,
) -> Source<i32> {
  let inputs = sources.len();
  Source::from_graph(GraphFragment::new(move |b| {
    let zip = b.add(ZipWithN::new(inputs, zipper).expect("valid input count"));
    for (port, source) in sources.iter().enumerate() {
      connect_source(b, source, zip.in_port(port));
    }
    Ok((zip.outlet(), b.not_used()))
  }))
  .add_attributes(Attributes::name("zipWithN"))
}

/// Fallible counterpart of [`zip_with_n_source`], preserving an exact error instance through
/// [`ZipWithN::try_new`].
fn try_zip_with_n_source<E: Error + Send + Sync + 'static>(
  sources: Vec<Source<i32>>,
  zipper: impl Fn(Vec<i32>) -> Result<i32, E> + Send + Sync + 'static,
) -> Source<i32> {
  let inputs = sources.len();
  Source::from_graph(GraphFragment::new(move |b| {
    let zip = b.add(ZipWithN::try_new(inputs, zipper).expect("valid input count"));
    for (port, source) in sources.iter().enumerate() {
      connect_source(b, source, zip.in_port(port));
    }
    Ok((zip.outlet(), b.not_used()))
  }))
  .add_attributes(Attributes::name("zipWithN"))
}

fn one_to_four_pair() -> Vec<Source<i32>> {
  vec![Source::from_vec((1..=4).collect()), Source::from_vec((1..=4).collect())]
}

#[test]
fn work_in_the_happy_case() {
  let mat = materializer();
  let probe = TestSubscriber::manual_probe();

  let mut b = GraphDsl::new();
  let zip = add_sum_zip_with_n(&mut b, 2);
  connect_source(&mut b, &Source::from_vec((1..=4).collect()), zip.in_port(0));
  connect_source(&mut b, &Source::from_vec((1..=4).map(|n| n * 10).collect()), zip.in_port(1));
  connect_probe(&mut b, zip.outlet(), &probe);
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
}

#[test]
fn work_in_the_sad_case() {
  let mat = materializer();
  let probe = TestSubscriber::manual_probe();

  let mut b = GraphDsl::new();
  let zip = b.add(ZipWithN::new(2, |row: Vec<i32>| row.into_iter().fold(1, |acc, n| acc / n)).expect("two inputs"));
  connect_source(&mut b, &Source::from_vec((1..=4).collect()), zip.in_port(0));
  connect_source(&mut b, &Source::from_vec((-2..=2).collect()), zip.in_port(1));
  connect_probe(&mut b, zip.outlet(), &probe);
  run_closed(b, &mat);

  let subscription = probe.expect_subscription();

  subscription.request(2).expect("request");
  probe.expect_next(0); // 1 / 1 / -2
  probe.expect_next(0); // 1 / 2 / -1

  subscription.request(2).expect("request");
  let error = probe.expect_error();
  assert_eq!(error.to_string(), "attempt to divide by zero");
  // The probe dilates the wait itself.
  assert!(probe.receive_within(Duration::from_millis(200)).is_empty());
}

#[test]
fn fail_stream_when_zipper_throws_and_supervision_is_stop() {
  let mat = materializer();
  let ex = StreamError::from_message("boom");
  let thrown = ex.clone();
  let result = try_zip_with_n_source(one_to_four_pair(), move |row| {
    if row[0] == 3 {
      Err(thrown.clone())
    } else {
      Ok(row.into_iter().sum())
    }
  })
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::stopping()))
  .run_with(&Sink::seq(), &mat)
  .expect("the stream runs");

  let error = await_some("the failed value", || result.value()).expect_err("the stream fails");
  assert!(error.same_instance(&ex), "expected {ex}, got {error}");
}

#[test]
fn fail_stream_when_zipper_throws_and_supervision_defaults_to_stop() {
  let mat = materializer();
  let ex = StreamError::from_message("boom");
  let thrown = ex.clone();
  let result = try_zip_with_n_source(one_to_four_pair(), move |row| {
    if row[0] == 3 {
      Err(thrown.clone())
    } else {
      Ok(row.into_iter().sum())
    }
  })
  .run_with(&Sink::seq(), &mat)
  .expect("the stream runs");

  let error = await_some("the failed value", || result.value()).expect_err("the stream fails");
  assert!(error.same_instance(&ex), "expected {ex}, got {error}");
}

#[test]
fn resume_when_zipper_throws_and_drop_failed_zipped_element() {
  let mat = materializer();
  let future = zip_with_n_source(one_to_four_pair(), |row| {
    assert_ne!(row[0], 3, "boom");
    row.into_iter().sum()
  })
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()))
  .run_with(&Sink::seq(), &mat)
  .expect("the stream runs");

  assert_eq!(await_result(&future), vec![2, 4, 8]);
}

#[test]
fn restart_when_zipper_throws_and_drop_failed_zipped_element() {
  let mat = materializer();
  let future = zip_with_n_source(one_to_four_pair(), |row| {
    assert_ne!(row[0], 3, "boom");
    row.into_iter().sum()
  })
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting()))
  .run_with(&Sink::seq(), &mat)
  .expect("the stream runs");

  assert_eq!(await_result(&future), vec![2, 4, 8]);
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

#[test]
fn work_with_3_inputs() {
  let mat = materializer();
  let probe = TestSubscriber::manual_probe();

  let mut b = GraphDsl::new();
  let zip = add_sum_zip_with_n(&mut b, 3);
  connect_source(&mut b, &Source::single(1), zip.in_port(0));
  connect_source(&mut b, &Source::single(2), zip.in_port(1));
  connect_source(&mut b, &Source::single(3), zip.in_port(2));
  connect_probe(&mut b, zip.outlet(), &probe);
  run_closed(b, &mat);

  let subscription = probe.expect_subscription();

  subscription.request(5).expect("request");
  probe.expect_next(6);

  probe.expect_complete();
}

#[test]
fn work_with_30_inputs() {
  let mat = materializer();
  let probe = TestSubscriber::manual_probe();

  let mut b = GraphDsl::new();
  let zip = add_sum_zip_with_n(&mut b, 30);
  for n in 0..30_i32 {
    connect_source(&mut b, &Source::single(n), zip.in_port(n as usize));
  }
  connect_probe(&mut b, zip.outlet(), &probe);
  run_closed(b, &mat);

  let subscription = probe.expect_subscription();

  subscription.request(1).expect("request");
  probe.expect_next((0..30_i32).sum());

  probe.expect_complete();
}
