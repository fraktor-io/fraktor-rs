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

//! Port of `stream-tests/.../scaladsl/FailedSourceSpec.scala`.

extern crate fraktor_actor;

use std::{error::Error, fmt};

use fraktor_stream_kernel::kernel::{
  boundary::Publisher,
  dsl::{Sink, Source},
  error::StreamError,
};
use fraktor_stream_testkit::testkit::TestSubscriber;

use super::stream_system::StreamSystem;

#[derive(Debug)]
struct RuntimeException;

impl fmt::Display for RuntimeException {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("RuntimeException")
  }
}

impl Error for RuntimeException {}

/// `expectSubscriptionAndError()`, which signals a demand of one before it waits for the error
/// (`StreamTestKit.scala:636-652`).
fn expect_subscription_and_error(subscriber: &TestSubscriber<i32>) -> StreamError {
  subscriber.expect_subscription().request(1).expect("request");
  subscriber.expect_error()
}

/// The Failed Source must: emit error immediately (`FailedSourceSpec.scala:26-37`).
#[test]
fn emit_error_immediately() {
  let mat = StreamSystem::start();
  let ex = StreamError::from_error(RuntimeException);
  let p = Source::failed(ex.clone()).run_with(&Sink::as_publisher(false), &mat).expect("the stream runs");
  let c = TestSubscriber::<i32>::manual_probe();
  p.subscribe(c.clone()).expect("subscribe");
  let error = expect_subscription_and_error(&c);
  assert!(error.same_instance(&ex), "unexpected error: {error}");

  // reject additional subscriber
  let c2 = TestSubscriber::<i32>::manual_probe();
  p.subscribe(c2.clone()).expect("subscribe");
  expect_subscription_and_error(&c2);
}
