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

//! Port of `stream-tests/.../scaladsl/FlowMapSpec.scala`.
//!
//! The original sets `initial-input-buffer-size = 2`. The stream on the actor system gets it as an attribute.
//! [`ScriptRunner`] drives the stage without an input boundary, so the setting has no effect there.

extern crate fraktor_actor;

use std::{collections::hash_map::RandomState, hash::BuildHasher, ops::RangeInclusive, sync::Arc};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::Publisher,
  dsl::{Sink, Source},
  operators::MapStage,
};
use fraktor_stream_testkit::testkit::{Script, ScriptRunner, TestSubscriber};

use super::stream_system::StreamSystem;

/// `TestConfig.RandomTestRange` with its default of ten tests (`TestConfig.scala:17-18`).
const RANDOM_TEST_RANGE: RangeInclusive<i32> = 1..=10;

/// `ThreadLocalRandom.current.nextInt()`: every `RandomState` has its own keys.
fn next_int() -> i32 {
  RandomState::new().hash_one(0_u8) as i32
}

/// A Map must: map (`FlowMapSpec.scala:27-33`).
#[test]
fn map() {
  let script = || {
    Script::new(RANDOM_TEST_RANGE.map(|_| {
      let x = next_int();
      (vec![x], vec![x.to_string()])
    }))
  };
  for _ in RANDOM_TEST_RANGE {
    ScriptRunner::run_script(script(), vec![Arc::new(MapStage::new(|x: i32| x.to_string()))]);
  }
}

/// A Map must: not blow up with high request counts (`FlowMapSpec.scala:35-54`).
#[test]
fn not_blow_up_with_high_request_counts() {
  let mat = StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"));
  let probe = TestSubscriber::<i32>::manual_probe();
  Source::from_vec(vec![1])
    .via_stage(MapStage::new(|x: i32| x + 1))
    .via_stage(MapStage::new(|x: i32| x + 1))
    .via_stage(MapStage::new(|x: i32| x + 1))
    .via_stage(MapStage::new(|x: i32| x + 1))
    .via_stage(MapStage::new(|x: i32| x + 1))
    .run_with(&Sink::as_publisher(false), &mat)
    .expect("the stream runs")
    .subscribe(probe.clone())
    .expect("subscribe");

  let subscription = probe.expect_subscription();
  for _ in 1..=10_000 {
    subscription.request(i64::from(i32::MAX)).expect("request");
  }

  probe.expect_next(6);
  probe.expect_complete();
}
