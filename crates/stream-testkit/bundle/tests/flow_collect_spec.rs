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

//! Port of `stream-tests/.../scaladsl/FlowCollectSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use std::ops::RangeInclusive;

use fraktor_stream_kernel::kernel::{attributes::Attributes, dsl::Source, supervision::SupervisionDecider};
use fraktor_stream_testkit::testkit::{Script, TestSink};

use super::{
  scripted_test::{random_bits, run_script},
  stream_system::StreamSystem,
};

/// `TestConfig.RandomTestRange` with its default of ten tests (`TestConfig.scala:17-18`).
const RANDOM_TEST_RANGE: RangeInclusive<i32> = 1..=10;

/// `random.nextInt(0, 10000)`, and its square as a string when it is even.
fn script() -> Script<i32, String> {
  Script::new(RANDOM_TEST_RANGE.map(|_| {
    let x = (random_bits() % 10_000) as i32;
    (vec![x], if x & 1 == 0 { vec![(x * x).to_string()] } else { Vec::new() })
  }))
}

/// A Collect must: collect (`FlowCollectSpec.scala:30-40`).
#[test]
fn collect() {
  let system = StreamSystem::start();
  for _ in RANDOM_TEST_RANGE {
    run_script(&system, script(), |flow| flow.collect(|x| (x % 2 == 0).then(|| (x * x).to_string())));
  }
}

/// A Collect must: restart when Collect throws (`FlowCollectSpec.scala:42-54`).
#[test]
fn restart_when_collect_throws() {
  Source::from_vec(vec![1, 2, 3])
    .collect(|x| {
      assert!(x != 2, "TE");
      Some(x)
    })
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting()))
    .run_with(&TestSink::probe(), &StreamSystem::start())
    .expect("the stream runs")
    .request(1)
    .expect_next(1)
    .request(1)
    .expect_next(3)
    .request(1)
    .expect_complete();
}
