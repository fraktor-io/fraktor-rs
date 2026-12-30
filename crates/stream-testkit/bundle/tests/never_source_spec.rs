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

//! Port of `stream-tests/.../scaladsl/NeverSourceSpec.scala`.

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_stream_kernel::kernel::{
  boundary::Publisher,
  dsl::{Sink, Source},
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::TestSubscriber;

use super::stream_system::StreamSystem;

/// The Never Source must: never completes (`NeverSourceSpec.scala:26-40`).
#[test]
fn never_completes() {
  let mat = StreamSystem::start();
  let never_source = Source::<i32>::never();
  let pub_sink = Sink::as_publisher(false);

  let never_pub = never_source.to_mat(pub_sink, Keep::right).run(&mat).expect("the stream runs");

  let c = TestSubscriber::manual_probe();
  never_pub.subscribe(c.clone()).expect("subscribe");
  let subs = c.expect_subscription();

  subs.request(1).expect("request");
  assert!(c.receive_within(Duration::from_millis(300)).is_empty(), "a signal of the source that never signals");

  subs.cancel().expect("cancel");
}
