// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowLimitSpec.scala`.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{dsl::Source, error::StreamLimitReachedError};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSink};

use super::flow_limit_weighted_spec::{assert_limit_reached, limited, limited_empty, stream_system};

fn input_source() -> Source<i32> {
  Source::from_vec((1..=6).collect())
}

/// Limit must: produce empty sequence when source is empty and n = 0 (`FlowLimitSpec.scala:28-34`).
#[test]
fn produce_empty_sequence_when_source_is_empty_and_n_is_0() {
  assert_eq!(limited_empty(Source::from_vec(Vec::<i32>::new()).limit(0)), None);
}

/// Limit must: produce output that is identical to the input when n = input.length (`FlowLimitSpec.scala:36-42`).
#[test]
fn produce_output_that_is_identical_to_the_input_when_n_is_the_input_length() {
  assert_eq!(limited(input_source().limit(6)), [1, 2, 3, 4, 5, 6]);
}

/// Limit must: produce output that is identical to the input when n > input.length (`FlowLimitSpec.scala:44-50`).
#[test]
fn produce_output_that_is_identical_to_the_input_when_n_is_greater_than_the_input_length() {
  assert_eq!(limited(input_source().limit(8)), [1, 2, 3, 4, 5, 6]);
}

/// Limit must: produce n messages before throwing a StreamLimitReachedException when n < input.size
/// (`FlowLimitSpec.scala:52-62`).
#[test]
fn produce_n_messages_before_throwing_a_stream_limit_reached_exception_when_n_is_less_than_the_input_size() {
  let mat = stream_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let probe = input_source().limit(4).run_with(&TestSink::probe(), &mat).expect("the stream runs");
    let error = probe.request(5).expect_next_n_elements([1, 2, 3, 4]).expect_error();
    assert_eq!(error.downcast_ref::<StreamLimitReachedError>(), Some(&StreamLimitReachedError::new(4)), "{error}");
  });
}

/// Limit must: throw a StreamLimitReachedException when n < 0 (`FlowLimitSpec.scala:64-72`).
#[test]
fn throw_a_stream_limit_reached_exception_when_n_is_negative() {
  assert_limit_reached(input_source().limit(-1), -1);
}
