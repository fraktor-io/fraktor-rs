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

//! Port of `stream-tests/.../scaladsl/LastSinkSpec.scala`.

extern crate fraktor_actor;

use std::{fmt::Debug, time::Duration};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::{NoSuchElementError, StreamError},
  operators::basic_sources_sinks::SinkValue,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::StreamTestKit;

use super::{
  stage_blueprint::{await_result, await_some_within},
  stream_system::StreamSystem,
};

/// `Await.result(source.runWith(sink), 1.second)`, once every stage has stopped.
fn run<T: Clone + Send + 'static>(
  source: &Source<i32, NotUsed>,
  sink: &Sink<i32, SinkValue<T>>,
) -> Result<T, StreamError> {
  let mat = StreamSystem::start();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let future = source.run_with(sink, &mat).expect("the stream runs");
    await_some_within(Duration::from_secs(1), "the materialized value", || future.value())
  })
}

fn yield_the_first_error<T: Clone + Debug + Send + 'static>(sink: &Sink<i32, SinkValue<T>>) {
  let ex = StreamError::from_message("ex");
  let error = run(&Source::failed(ex.clone()), sink).expect_err("the stream fails");
  assert!(error.same_instance(&ex), "unexpected error: {error}");
}

/// `source.runWith(sink).futureValue`, once every stage has stopped.
fn future_value<T: Clone + Send + 'static>(source: &Source<i32, NotUsed>, sink: &Sink<i32, SinkValue<T>>) -> T {
  let mat = StreamSystem::start();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    await_result(&source.run_with(sink, &mat).expect("the stream runs"))
  })
}

/// A Flow with Sink.last must: yield the last value (`LastSinkSpec.scala:30-38`).
#[test]
fn last_yields_the_last_value() {
  assert_eq!(future_value(&Source::from_vec((1..=10).collect()), &Sink::last()), 10);
}

/// A Flow with Sink.last must: yield the first error (`LastSinkSpec.scala:40-45`).
#[test]
fn last_yields_the_first_error() {
  yield_the_first_error(&Sink::last());
}

/// A Flow with Sink.last must: yield NoSuchElementException for empty stream (`LastSinkSpec.scala:47-51`).
#[test]
fn last_yields_no_such_element_error_for_empty_stream() {
  let error = run(&Source::empty(), &Sink::last()).expect_err("the stream has no last element");
  assert!(error.downcast_ref::<NoSuchElementError>().is_some(), "unexpected error: {error:?}");
  assert_eq!(error.to_string(), "last of empty stream");
}

/// A Flow with Sink.lastOption must: yield the last value (`LastSinkSpec.scala:56-58`).
#[test]
fn last_option_yields_the_last_value() {
  let source = Source::from_vec((1..=42).collect()).via(Flow::from_function(|element| element));
  assert_eq!(run(&source, &Sink::last_option()).expect("the stream succeeds"), Some(42));
}

/// A Flow with Sink.lastOption must: yield the first error (`LastSinkSpec.scala:60-65`).
#[test]
fn last_option_yields_the_first_error() {
  yield_the_first_error(&Sink::last_option());
}

/// A Flow with Sink.lastOption must: yield None for empty stream (`LastSinkSpec.scala:67-76`).
#[test]
fn last_option_yields_none_for_empty_stream() {
  assert_eq!(future_value(&Source::empty(), &Sink::last_option()), None);
}
