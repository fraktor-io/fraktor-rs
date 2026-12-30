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

//! Port of `stream-tests/.../scaladsl/FlowTakeSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
};
use fraktor_stream_testkit::testkit::TestSubscriber;

use super::{
  flow_drop_spec::{numbers, random_count},
  scripted_test::run_script,
  stage_blueprint::await_some,
  stream_system::StreamSystem,
};

/// `initial-input-buffer-size = 2` (`FlowTakeSpec.scala:27-29`).
fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// A Take must: take (`FlowTakeSpec.scala:35-44`).
#[test]
fn take() {
  let system = stream_system();
  for _ in 1..=10 {
    let d = random_count();
    run_script(&system, numbers(|n| n <= d), |flow| flow.take(d));
  }
}

/// A Take must: not take anything for negative n (`FlowTakeSpec.scala:46-51`).
#[test]
fn not_take_anything_for_negative_n() {
  let mat = stream_system();
  let probe = TestSubscriber::<i32>::manual_probe();
  Source::from_vec(vec![1, 2, 3]).take(-1).to(Sink::from_subscriber(probe.clone())).run(&mat).expect("the stream runs");
  probe.expect_subscription().request(10).expect("request");
  probe.expect_complete();
}

/// A Take must: complete eagerly when zero or less is taken independently of upstream completion
/// (`FlowTakeSpec.scala:53-56`).
#[test]
fn complete_eagerly_when_zero_or_less_is_taken_independently_of_upstream_completion() {
  let mat = stream_system();
  for count in [0, -1] {
    let done = Source::<i32, _>::maybe().take(count).run_with(&Sink::ignore(), &mat).expect("the stream runs");
    await_some("the end of the stream", || done.value()).expect("take completes the stream");
  }
}
