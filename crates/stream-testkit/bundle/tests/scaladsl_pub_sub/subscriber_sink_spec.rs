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

//! Port of `stream-tests/.../scaladsl/SubscriberSinkSpec.scala`.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
};
use fraktor_stream_testkit::testkit::TestSubscriber;

use crate::stream_system::StreamSystem;

/// `SubscriberSinkSpec.scala:25-34`, with `initial-input-buffer-size = 2` (`:19-21`).
#[test]
fn publish_elements_to_the_subscriber() {
  let mat = StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"));
  let c = TestSubscriber::<i32>::manual_probe();
  Source::from_vec(vec![1, 2, 3]).to(Sink::from_subscriber(c.clone())).run(&mat).expect("the stream runs");
  let s = c.expect_subscription();
  s.request(3).expect("request");
  c.expect_next(1);
  c.expect_next(2);
  c.expect_next(3);
  c.expect_complete();
}
