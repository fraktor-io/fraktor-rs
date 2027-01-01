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

//! Port of `stream-tests/.../scaladsl/FlowScanSpec.scala`.
//!
//! `require(current > 0)` is an `Err` of `AccumulateStage::try_scan`. Scala adds `Int`s with wrap-around, so the
//! sums here do too.

extern crate fraktor_actor;

use std::{error::Error, fmt, time::Duration};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Source},
  error::StreamError,
  operators::AccumulateStage,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::TestSink;

use super::{
  scaladsl_window::with_operator,
  scripted_test::random_bits,
  stage_blueprint::{await_seq, await_some, concat, head},
  stream_system::StreamSystem,
};

#[derive(Debug)]
struct TestError(&'static str);

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for TestError {}

fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// `scan(0)(_ + _)`.
fn sums() -> AccumulateStage<i32, i32> {
  AccumulateStage::scan(0, |sum: &mut i32, element: i32| *sum = sum.wrapping_add(element))
}

/// `scan(s)`: `Await.result(s.scan(0)(_ + _).runFold(Seq.empty[Int])(_ :+ _), duration)`
/// (`FlowScanSpec.scala:35-36`).
fn scan(source: Source<i32, NotUsed>) -> Result<Vec<i32>, StreamError> {
  let fold = AccumulateStage::fold(Vec::new(), |all: &mut Vec<i32>, element: i32| all.push(element));
  let system = stream_system();
  let result = source.via_stage(sums()).via_stage(fold).run_with(&head(), &system).expect("the stream runs");
  await_some("the scanned elements", || result.value())
}

/// `Vector.scan(0)(_ + _)`.
fn scanned(elements: &[i32]) -> Vec<i32> {
  let sums = elements.iter().scan(0_i32, |sum, element| {
    *sum = sum.wrapping_add(*element);
    Some(*sum)
  });
  [0].into_iter().chain(sums).collect()
}

/// The elements that `Source(List(1, 3, -1, 5, 7))` gives through a scan that requires `current > 0`.
fn supervised_scan(decider: SupervisionDecider) -> Vec<i32> {
  let stage = AccumulateStage::try_scan(0, |old: &mut i32, current: i32| {
    if current <= 0 {
      return Err(TestError("requirement failed"));
    }
    *old += current;
    Ok(())
  });
  let scan = Flow::from_function(|element: i32| element)
    .via_stage(stage)
    .with_attributes(Attributes::supervision_strategy(decider));
  Source::from_vec(vec![1, 3, -1, 5, 7])
    .via(scan)
    .run_with(&TestSink::probe(), &stream_system())
    .expect("the stream runs")
    .to_strict(Duration::from_secs(3))
}

/// A Scan must: Scan (`FlowScanSpec.scala:38-41`).
#[test]
fn scan_elements() {
  let length = 100 + random_bits() % 900;
  let v: Vec<i32> = (0..length).map(|_| random_bits() as i32).collect();
  assert_eq!(scan(Source::from_vec(v.clone())).expect("the stream succeeds"), scanned(&v));
}

/// A Scan must: Scan empty failed (`FlowScanSpec.scala:43-46`).
#[test]
fn scan_empty_failed() {
  let e = StreamError::from_error(TestError("fail!"));
  let error = scan(Source::failed(e.clone())).expect_err("the stream fails");
  assert!(error.same_instance(&e), "unexpected error: {error}");
}

/// A Scan must: Scan empty (`FlowScanSpec.scala:48-50`).
#[test]
fn scan_empty() {
  assert_eq!(scan(Source::from_vec(Vec::new())).expect("the stream succeeds"), scanned(&[]));
}

/// A Scan must: emit values promptly (`FlowScanSpec.scala:52-55`).
#[test]
fn emit_values_promptly() {
  let source = Source::single(1).via(concat(Source::maybe())).via_stage(sums()).via(with_operator(|flow| flow.take(2)));
  assert_eq!(await_seq(&source, &stream_system()), [0, 1]);
}

/// A Scan must: restart properly (`FlowScanSpec.scala:57-67`).
#[test]
fn restart_properly() {
  assert_eq!(supervised_scan(SupervisionDecider::restarting()), [0, 1, 4, 0, 5, 12]);
}

/// A Scan must: resume properly (`FlowScanSpec.scala:69-79`).
#[test]
fn resume_properly() {
  assert_eq!(supervised_scan(SupervisionDecider::resuming()), [0, 1, 4, 9, 16]);
}

/// A Scan must: scan normally for empty source (`FlowScanSpec.scala:81-89`).
#[test]
fn scan_normally_for_empty_source() {
  Source::from_vec(Vec::new())
    .via_stage(sums())
    .run_with(&TestSink::probe(), &stream_system())
    .expect("the stream runs")
    .request(2)
    .expect_next(0)
    .expect_complete();
}

/// A Scan must: fail when upstream failed (`FlowScanSpec.scala:91-99`).
#[test]
fn fail_when_upstream_failed() {
  let ex = StreamError::from_error(TestError(""));
  Source::failed(ex.clone())
    .via_stage(sums())
    .run_with(&TestSink::probe(), &stream_system())
    .expect("the stream runs")
    .request(2)
    .expect_next_or_error(0, &ex);
}
