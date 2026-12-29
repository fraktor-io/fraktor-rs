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

//! Port of `stream-tests/.../scaladsl/FlowDropWithinSpec.scala`.
//!
//! The time factor scales the window together with the waits, so that their order stays the one of the
//! original.

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_stream_kernel::kernel::dsl::{Sink, Source};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSubscriber};

use super::{expect_no_message_for, with_operator};
use crate::{stream_system::StreamSystem, stream_test_kit_spec::dilated};

const WINDOW: Duration = Duration::from_secs(1);
const ONE_DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// `FlowDropWithinSpec.scala:25-52`.
#[test]
fn deliver_elements_after_the_duration_but_not_before() {
  let mat = StreamSystem::start();
  let mut input = 1..;
  let (p, c) = (TestPublisher::<i32>::manual_probe(), TestSubscriber::<i32>::manual_probe());
  Source::from_publisher(p.clone())
    .via(with_operator(|flow| flow.drop_within(dilated(WINDOW))))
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
  expect_no_message_for(&c, Duration::from_millis(1500));

  input.by_ref().take(demand3 as usize).for_each(|n| p.send_next(n));
  for n in demand1 + demand2 + 1..=demand1 + demand2 + demand3 {
    c.expect_next(n as i32);
  }
  p.send_complete();
  c.expect_complete();
  expect_no_message_for(&c, Duration::from_millis(200));
}

/// `FlowDropWithinSpec.scala:54-62`.
#[test]
fn deliver_completion_even_before_the_duration() {
  let mat = StreamSystem::start();
  let (upstream, downstream) = (TestPublisher::<i32>::probe(), TestSubscriber::<i32>::probe());
  Source::from_publisher(upstream.clone())
    .via(with_operator(|flow| flow.drop_within(ONE_DAY)))
    .run_with(&Sink::from_subscriber(downstream.clone()), &mat)
    .expect("the stream runs");

  // The probe of Pekko waits for its subscription in `sendComplete`.
  upstream.expect_subscription();
  upstream.send_complete();
  // `expectSubscriptionAndComplete()` (`StreamTestKit.scala:702-707`).
  downstream.expect_subscription().request(1).expect("request");
  downstream.expect_complete();
}
