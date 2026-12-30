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

//! Port of `stream-tests/.../scaladsl/FlowFilterSpec.scala`.

extern crate fraktor_actor;

use std::{ops::RangeInclusive, time::Duration};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  supervision::SupervisionDecider,
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{Script, TestPublisher, TestSink, TestSubscriber};

use super::{
  scripted_test::{random_bits, run_script},
  stream_system::StreamSystem,
};

/// `TestConfig.RandomTestRange` with its default of ten tests (`TestConfig.scala:17-18`).
const RANDOM_TEST_RANGE: RangeInclusive<i32> = 1..=10;

fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// A script of random elements, of which only those that satisfy `kept` come out.
fn script(kept: fn(i32) -> bool) -> Script<i32, i32> {
  Script::new(RANDOM_TEST_RANGE.map(|_| {
    let x = random_bits() as i32;
    (vec![x], if kept(x) { vec![x] } else { Vec::new() })
  }))
}

/// A Filter must: filter (`FlowFilterSpec.scala:35-41`).
#[test]
fn filter() {
  let system = stream_system();
  for _ in RANDOM_TEST_RANGE {
    run_script(&system, script(|x| x & 1 == 0), |flow| flow.filter(|x| x % 2 == 0));
  }
}

/// A Filter must: not blow up with high request counts (`FlowFilterSpec.scala:43-58`).
#[test]
fn not_blow_up_with_high_request_counts() {
  let mat = stream_system();
  let probe = TestSubscriber::<i32>::manual_probe();
  let mut elements = vec![0; 1000];
  elements.push(1);
  Source::from_vec(elements)
    .filter(|x| *x != 0)
    .to_mat(Sink::from_subscriber(probe.clone()), Keep::right)
    .with_attributes(Attributes::input_buffer(1, 1).expect("a valid buffer"))
    .run(&mat)
    .expect("the stream runs");

  let subscription = probe.expect_subscription();
  for _ in 1..=10_000 {
    subscription.request(i64::from(i32::MAX)).expect("request");
  }

  probe.expect_next(1);
  probe.expect_complete();
}

/// A Filter must: continue if error (`FlowFilterSpec.scala:60-72`).
#[test]
fn continue_if_error() {
  Source::from_vec(vec![1, 2, 3])
    .filter(|x| {
      assert!(*x != 2, "TEST");
      true
    })
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()))
    .run_with(&TestSink::probe(), &stream_system())
    .expect("the stream runs")
    .request(3)
    .expect_next(1)
    .expect_next(3)
    .expect_complete();
}

/// A Filter must: filter out elements without demand (`FlowFilterSpec.scala:74-95`).
#[test]
fn filter_out_elements_without_demand() {
  let mat = stream_system();
  let in_probe = TestPublisher::<i32>::probe();
  let out_probe = Source::from_publisher(in_probe.clone())
    .filter(|x| *x > 1000)
    .to_mat(TestSink::probe(), Keep::right)
    .add_attributes(Attributes::input_buffer(1, 1).expect("a valid buffer"))
    .run(&mat)
    .expect("the stream runs");

  out_probe.expect_subscription();
  // none of those should fail even without demand
  for element in [1, 2, 3, 4, 5, 1001, 1002] {
    in_probe.send_next(element);
  }

  // now the buffer should be full (1 internal buffer, 1 async buffer at source probe)
  assert_eq!(in_probe.receive_within(Duration::from_millis(100)), []);
  assert_eq!(in_probe.pending_request(), 0);

  in_probe.send_complete(); // to test later that completion is buffered as well

  out_probe.request(1).expect_next(1001);
  out_probe.request(1).expect_next(1002);
  out_probe.expect_complete();
}

/// A Filter must: complete without demand if remaining elements are filtered out (`FlowFilterSpec.scala:96-98`).
#[test]
fn complete_without_demand_if_remaining_elements_are_filtered_out() {
  let mat = stream_system();
  let probe = Source::from_vec((1..=1000).collect())
    .filter(|x| *x > 1000)
    .run_with(&TestSink::probe(), &mat)
    .expect("the stream runs");
  probe.expect_subscription();
  probe.expect_complete();
}

/// A FilterNot must: filter based on inverted predicate (`FlowFilterSpec.scala:102-109`).
#[test]
fn filter_based_on_inverted_predicate() {
  let system = stream_system();
  for _ in RANDOM_TEST_RANGE {
    run_script(&system, script(|x| x & 1 == 1), |flow| flow.filter_not(|x| x % 2 == 0));
  }
}
