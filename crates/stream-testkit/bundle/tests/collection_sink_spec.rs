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

//! Port of `stream-tests/.../scaladsl/CollectionSinkSpec.scala` (Pekko v2.0.0).
//!
//! `Seq` is a `Vec` here, and `Vector` is a `VecDeque`, so that the two groups build different collections.

extern crate fraktor_actor;

use std::collections::VecDeque;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::AbruptTerminationError,
  operators::basic_sources_sinks::SinkValue,
};
use fraktor_stream_testkit::testkit::TestPublisher;

use super::{
  stage_blueprint::{await_result, await_some},
  stream_system::StreamSystem,
};

/// `initial-input-buffer-size = 2` (`CollectionSinkSpec.scala:26-28`).
fn start() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// Sink.collection when using Seq as Collection must: return a Seq\[T\] from a Source
/// (`CollectionSinkSpec.scala:32-37`).
#[test]
fn using_seq_return_a_seq_from_a_source() {
  let input: Vec<i32> = (1..=6).collect();
  let future: SinkValue<Vec<i32>> =
    Source::from_vec(input.clone()).run_with(&Sink::collection(), &start()).expect("the stream runs");
  assert_eq!(await_result(&future), input);
}

/// Sink.collection when using Seq as Collection must: return an empty Seq\[T\] from an empty Source
/// (`CollectionSinkSpec.scala:39-44`).
#[test]
fn using_seq_return_an_empty_seq_from_an_empty_source() {
  let input: Vec<i32> = Vec::new();
  let future: SinkValue<Vec<i32>> =
    Source::from_vec(input.clone()).run_with(&Sink::collection(), &start()).expect("the stream runs");
  assert_eq!(await_result(&future), input);
}

/// Sink.collection when using Seq as Collection must: fail the future on abrupt termination
/// (`CollectionSinkSpec.scala:46-52`).
#[test]
fn using_seq_fail_the_future_on_abrupt_termination() {
  let mat = start();
  let probe = TestPublisher::<()>::probe();
  let future: SinkValue<Vec<()>> =
    Source::from_publisher(probe).run_with(&Sink::collection(), &mat).expect("the stream runs");
  mat.shutdown();
  let error = await_some("the failed value", || future.value()).expect_err("the stream was terminated");
  assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "unexpected error: {error}");
}

/// Sink.collection when using Vector as Collection must: return a Vector\[T\] from a Source
/// (`CollectionSinkSpec.scala:55-60`).
#[test]
fn using_vector_return_a_vector_from_a_source() {
  let input: Vec<i32> = (1..=6).collect();
  let future: SinkValue<VecDeque<i32>> =
    Source::from_vec(input.clone()).run_with(&Sink::collection(), &start()).expect("the stream runs");
  assert_eq!(await_result(&future), VecDeque::from(input));
}

/// Sink.collection when using Vector as Collection must: return an empty Vector\[T\] from an empty Source
/// (`CollectionSinkSpec.scala:62-68`).
#[test]
fn using_vector_return_an_empty_vector_from_an_empty_source() {
  let sink = Sink::<i32, SinkValue<VecDeque<i32>>>::collection();
  let future = Source::from_vec(Vec::new()).run_with(&sink, &start()).expect("the stream runs");
  assert_eq!(await_result(&future), VecDeque::new());
}
