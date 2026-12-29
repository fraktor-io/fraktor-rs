// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2021-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/SourceFromPublisherSpec.scala`.
//!
//! The only case is `pendingUntilFixed`: Pekko v2.0.0 does not meet its expectation of a request for 2. The
//! source is no stage, so its attributes do not reach the input boundary, which takes its size from the stage
//! that owns the inlet (`PhasedFusingActorMaterializer.scala:817`).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
};
use fraktor_stream_testkit::testkit::TestPublisher;

use crate::stream_system::StreamSystem;

/// `max-input-buffer-size` of the default settings.
const DEFAULT_MAX_INPUT_BUFFER: i64 = 16;

/// `SourceFromPublisherSpec.scala:32-36`, with the request that Pekko v2.0.0 sends in place of the expected 2.
#[test]
fn input_buffer_of_the_source_does_not_reach_the_boundary() {
  let mat = StreamSystem::start();
  let publisher = TestPublisher::<i32>::probe();
  Source::from_publisher(publisher.clone())
    .add_attributes(Attributes::input_buffer(1, 2).expect("a valid buffer"))
    .run_with(&Sink::ignore(), &mat)
    .expect("the stream runs");
  assert_eq!(publisher.expect_request(), DEFAULT_MAX_INPUT_BUFFER);
}
