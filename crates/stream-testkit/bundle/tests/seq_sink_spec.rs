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

//! Port of `stream-tests/.../scaladsl/SeqSinkSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::AbruptTerminationError,
};
use fraktor_stream_testkit::testkit::TestPublisher;

use super::{
  stage_blueprint::{await_result, await_some},
  stream_system::StreamSystem,
};

/// `initial-input-buffer-size = 2` (`SeqSinkSpec.scala:25-27`).
fn start() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// Sink.toSeq must: return a Seq\[T\] from a Source (`SeqSinkSpec.scala:30-35`).
#[test]
fn return_a_seq_from_a_source() {
  let input: Vec<i32> = (1..=6).collect();
  let future = Source::from_vec(input.clone()).run_with(&Sink::seq(), &start()).expect("the stream runs");
  assert_eq!(await_result(&future), input);
}

/// Sink.toSeq must: return an empty Seq\[T\] from an empty Source (`SeqSinkSpec.scala:37-42`).
#[test]
fn return_an_empty_seq_from_an_empty_source() {
  let future = Source::from_vec(Vec::<i32>::new()).run_with(&Sink::seq(), &start()).expect("the stream runs");
  assert_eq!(await_result(&future), Vec::<i32>::new());
}

/// Sink.toSeq must: fail the future on abrupt termination (`SeqSinkSpec.scala:44-51`).
#[test]
fn fail_the_future_on_abrupt_termination() {
  let mat = start();
  let probe = TestPublisher::<i32>::probe();
  let future = Source::from_publisher(probe).run_with(&Sink::seq(), &mat).expect("the stream runs");
  mat.shutdown();
  let error = await_some("the failed value", || future.value()).expect_err("the stream was terminated");
  assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "unexpected error: {error}");
}
