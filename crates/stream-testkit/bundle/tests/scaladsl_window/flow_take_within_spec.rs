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

//! Port of `stream-tests/.../scaladsl/FlowTakeWithinSpec.scala`.
//!
//! The time factor scales the window together with the waits, so that their order stays the one of the
//! original.

extern crate fraktor_actor;

use std::time::{Duration, Instant};

use fraktor_stream_kernel::kernel::dsl::{Sink, Source};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSubscriber};

use super::{expect_no_message_for, with_operator};
use crate::{stream_system::StreamSystem, stream_test_kit_spec::dilated};

const WINDOW: Duration = Duration::from_secs(1);
const SILENCE: Duration = Duration::from_millis(200);

/// `FlowTakeWithinSpec.scala:25-53`.
#[test]
fn deliver_elements_within_the_duration_but_not_afterwards() {
  let mat = StreamSystem::start();
  let mut input = 1..;
  let (p, c) = (TestPublisher::<i32>::manual_probe(), TestSubscriber::<i32>::manual_probe());
  Source::from_publisher(p.clone())
    .via(with_operator(|flow| flow.take_within(dilated(WINDOW))))
    .to(Sink::from_subscriber(c.clone()))
    .run(&mat)
    .expect("the stream runs");
  p.expect_subscription();
  c.expect_subscription().request(100).expect("request");

  let demand1 = p.expect_request();
  input.by_ref().take(demand1 as usize).for_each(|n| p.send_next(n));
  let demand2 = p.expect_request();
  input.by_ref().take(demand2 as usize).for_each(|n| p.send_next(n));
  let demand3 = p.expect_request();
  for n in 1..=(demand1 + demand2) as i32 {
    c.expect_next(n);
  }
  // `within(2.seconds)`.
  let start = Instant::now();
  c.expect_complete();
  assert!(start.elapsed() <= dilated(Duration::from_secs(2)), "the completion came late");

  input.by_ref().take(demand3 as usize).for_each(|n| p.send_next(n));
  expect_no_message_for(&c, SILENCE);
}

/// `FlowTakeWithinSpec.scala:55-66`.
#[test]
fn deliver_buffered_elements_on_complete_before_the_timeout() {
  let mat = StreamSystem::start();
  let c = TestSubscriber::<i32>::manual_probe();
  Source::from_vec(vec![1, 2, 3])
    .via(with_operator(|flow| flow.take_within(dilated(WINDOW))))
    .to(Sink::from_subscriber(c.clone()))
    .run(&mat)
    .expect("the stream runs");
  let subscription = c.expect_subscription();
  expect_no_message_for(&c, SILENCE);
  subscription.request(100).expect("request");
  c.expect_next(1).expect_next(2).expect_next(3).expect_complete();
  expect_no_message_for(&c, SILENCE);
}
