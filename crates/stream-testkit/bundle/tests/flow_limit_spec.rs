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
//!
//! There is no `Flow.limit` (`Flow.scala:1927`) yet. The cases run `FlowWithContext::limit`, through which each element
//! carries an empty context.
//!
//! The cases at `:52-62` and `:64-72` are open. They expect a `StreamLimitReachedException`, and `limit` fails with
//! an error that has only a message. The second one also needs a negative limit, and `limit` takes a `u64`.

extern crate fraktor_actor;

use super::{
  flow_limit_weighted_spec::{limited, limited_empty},
  scaladsl_window::with_operator,
};

/// Limit must: produce empty sequence when source is empty and n = 0 (`FlowLimitSpec.scala:28-34`).
#[test]
fn produce_empty_sequence_when_source_is_empty_and_n_is_0() {
  assert_eq!(limited_empty(with_operator(|flow| flow.limit(0))), None);
}

/// Limit must: produce output that is identical to the input when n = input.length (`FlowLimitSpec.scala:36-42`).
#[test]
fn produce_output_that_is_identical_to_the_input_when_n_is_the_input_length() {
  assert_eq!(limited((1..=6).collect(), with_operator(|flow| flow.limit(6))), [1, 2, 3, 4, 5, 6]);
}

/// Limit must: produce output that is identical to the input when n > input.length (`FlowLimitSpec.scala:44-50`).
#[test]
fn produce_output_that_is_identical_to_the_input_when_n_is_greater_than_the_input_length() {
  assert_eq!(limited((1..=6).collect(), with_operator(|flow| flow.limit(8))), [1, 2, 3, 4, 5, 6]);
}
