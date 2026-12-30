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

//! Port of `stream-tests/.../scaladsl/FlowDropSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use std::ops::RangeInclusive;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
};
use fraktor_stream_testkit::testkit::{Script, TestSubscriber};

use super::{
  scripted_test::{random_bits, run_script},
  stream_system::StreamSystem,
};

/// `TestConfig.RandomTestRange` with its default of ten tests (`TestConfig.scala:17-18`).
const RANDOM_TEST_RANGE: RangeInclusive<i32> = 1..=10;

/// `initial-input-buffer-size = 2` (`FlowDropSpec.scala:21-23`).
fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// `Math.min(Math.max(random.nextInt(-10, 60), 0), 50)`.
pub(crate) fn random_count() -> i64 {
  ((random_bits() % 70) as i64 - 10).clamp(0, 50)
}

/// The numbers of the test range, of which only those that satisfy `kept` come out.
pub(crate) fn numbers(kept: impl Fn(i64) -> bool) -> Script<i32, i32> {
  Script::new(RANDOM_TEST_RANGE.map(|n| (vec![n], if kept(i64::from(n)) { vec![n] } else { Vec::new() })))
}

/// A Drop must: drop (`FlowDropSpec.scala:27-36`).
#[test]
fn drop() {
  let system = stream_system();
  for _ in RANDOM_TEST_RANGE {
    let d = random_count();
    run_script(&system, numbers(|n| n > d), |flow| flow.drop(d));
  }
}

/// A Drop must: not drop anything for negative n (`FlowDropSpec.scala:38-46`).
#[test]
fn not_drop_anything_for_negative_n() {
  let mat = stream_system();
  let probe = TestSubscriber::manual_probe();
  Source::from_vec(vec![1, 2, 3]).drop(-1).to(Sink::from_subscriber(probe.clone())).run(&mat).expect("the stream runs");
  probe.expect_subscription().request(10).expect("request");
  probe.expect_next(1);
  probe.expect_next(2);
  probe.expect_next(3);
  probe.expect_complete();
}
