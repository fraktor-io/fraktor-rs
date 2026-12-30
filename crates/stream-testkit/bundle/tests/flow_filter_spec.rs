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
//!
//! The cases at `:74-95` and `:96-98` are open. They need the stage of `Flow.filter` (`Flow.scala:1569`), which pulls
//! in `preStart` and holds one element until it is asked for (`Ops.scala:105-139`). The other cases run
//! `FlowWithContext::filter`, which pulls only on demand, as Pekko's does (`FlowWithContextOps.scala:215-216`).

extern crate fraktor_actor;

use std::ops::RangeInclusive;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  supervision::SupervisionDecider,
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{Script, TestSink, TestSubscriber};

use super::{
  scaladsl_window::with_operator,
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
    run_script(&system, script(|x| x & 1 == 0), |flow| flow.via(with_operator(|flow| flow.filter(|x| x % 2 == 0))));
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
    .via(with_operator(|flow| flow.filter(|x| *x != 0)))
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
    .via(with_operator(|flow| {
      flow.filter(|x| {
        assert!(*x != 2, "TEST");
        true
      })
    }))
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()))
    .run_with(&TestSink::probe(), &stream_system())
    .expect("the stream runs")
    .request(3)
    .expect_next(1)
    .expect_next(3)
    .expect_complete();
}

/// A FilterNot must: filter based on inverted predicate (`FlowFilterSpec.scala:102-109`).
#[test]
fn filter_based_on_inverted_predicate() {
  let system = stream_system();
  for _ in RANDOM_TEST_RANGE {
    run_script(&system, script(|x| x & 1 == 1), |flow| flow.via(with_operator(|flow| flow.filter_not(|x| x % 2 == 0))));
  }
}
