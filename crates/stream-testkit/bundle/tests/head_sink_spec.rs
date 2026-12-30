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

//! Port of `stream-tests/.../scaladsl/HeadSinkSpec.scala`.

extern crate fraktor_actor;

use std::{fmt::Debug, time::Duration};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::Publisher,
  dsl::{Flow, Sink, Source},
  error::{AbruptTerminationError, NoSuchElementError, StreamError},
  operators::basic_sources_sinks::{HeadOptionSink, SinkValue},
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{PublisherEvent, StreamTestKit, TestPublisher};

use super::{
  from_materialization_spec::sink_of,
  stage_blueprint::{await_result, await_some, await_some_within, head},
  stream_system::StreamSystem,
};

/// `initial-input-buffer-size = 2` (`HeadSinkSpec.scala:25-27`).
fn start() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// `Sink.headOption`.
fn head_option<T: Send + 'static>() -> Sink<T, SinkValue<Option<T>>> {
  sink_of(HeadOptionSink::new())
}

/// `Await.result(future, max)`.
fn await_within<T: Clone>(future: &SinkValue<T>, max: Duration) -> Result<T, StreamError> {
  await_some_within(max, "the materialized value", || future.value())
}

/// Sends 42 to `sink` behind `map(identity)`, and expects `expected` within 100 milliseconds and then the
/// cancellation of the upstream.
fn yield_the_first_value<T: Clone + PartialEq + Debug + Send + 'static>(sink: &Sink<i32, SinkValue<T>>, expected: T) {
  let mat = start();
  let p = TestPublisher::<i32>::manual_probe();
  let f = Source::from_publisher(p.clone())
    .via(Flow::from_function(|element| element))
    .run_with(sink, &mat)
    .expect("the stream runs");
  p.expect_subscription();
  p.expect_request();
  p.send_next(42);
  assert_eq!(await_within(&f, Duration::from_millis(100)).expect("the stream succeeds"), expected);
  while p.expect_event() != PublisherEvent::CancelSubscription {}
}

fn yield_the_first_error() {
  let mat = start();
  let ex = StreamError::from_message("ex");
  let f = Source::<i32>::failed(ex.clone()).run_with(&head(), &mat).expect("the stream runs");
  let error = await_within(&f, Duration::from_secs(1)).expect_err("the stream fails");
  assert!(error.same_instance(&ex), "unexpected error: {error}");
}

/// A Flow with Sink.head must: yield the first value for simple source (`HeadSinkSpec.scala:31-40`).
#[test]
fn head_yields_the_first_value_for_simple_source() {
  let mat = start();
  let result = Source::from_vec((1..=10).collect()).run_with(&head(), &mat).expect("the stream runs");
  assert_eq!(await_result(&result), 1);
}

/// A Flow with Sink.head must: yield the first value (`HeadSinkSpec.scala:42-50`).
#[test]
fn head_yields_the_first_value() {
  yield_the_first_value(&head(), 42);
}

/// A Flow with Sink.head must: yield the first value when actively constructing (`HeadSinkSpec.scala:52-64`).
#[test]
fn head_yields_the_first_value_when_actively_constructing() {
  let mat = start();
  let p = TestPublisher::<i32>::manual_probe();
  let (subscriber, f) = Source::as_subscriber().to_mat(head(), Keep::both).run(&mat).expect("the stream runs");
  p.subscribe(subscriber).expect("the source takes the publisher");
  p.expect_subscription();
  p.expect_request();
  p.send_next(42);
  assert_eq!(await_within(&f, Duration::from_millis(100)).expect("the stream succeeds"), 42);
  while p.expect_event() != PublisherEvent::CancelSubscription {}
}

/// A Flow with Sink.head must: yield the first error (`HeadSinkSpec.scala:66-71`).
#[test]
fn head_yields_the_first_error() {
  yield_the_first_error();
}

/// A Flow with Sink.head must: yield NoSuchElementException for empty stream (`HeadSinkSpec.scala:73-77`).
#[test]
fn head_yields_no_such_element_error_for_empty_stream() {
  let mat = start();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let f = Source::<i32>::empty().run_with(&head(), &mat).expect("the stream runs");
    let error = await_within(&f, Duration::from_secs(1)).expect_err("the stream has no first element");
    assert!(error.downcast_ref::<NoSuchElementError>().is_some(), "unexpected error: {error:?}");
    assert_eq!(error.to_string(), "head of empty stream");
  });
}

/// A Flow with Sink.headOption must: yield the first value (`HeadSinkSpec.scala:82-90`).
#[test]
fn head_option_yields_the_first_value() {
  yield_the_first_value(&head_option(), Some(42));
}

/// A Flow with Sink.headOption must: yield the first error (`HeadSinkSpec.scala:92-97`). The original runs
/// `Sink.head` here as well.
#[test]
fn head_option_yields_the_first_error() {
  yield_the_first_error();
}

/// A Flow with Sink.headOption must: yield None for empty stream (`HeadSinkSpec.scala:99-101`).
#[test]
fn head_option_yields_none_for_empty_stream() {
  let mat = start();
  let f = Source::<i32>::from_vec(Vec::new()).run_with(&head_option(), &mat).expect("the stream runs");
  assert_eq!(await_within(&f, Duration::from_secs(1)).expect("the stream succeeds"), None);
}

/// A Flow with Sink.headOption must: fail on abrupt termination (`HeadSinkSpec.scala:103-112`).
#[test]
fn head_option_fails_on_abrupt_termination() {
  let mat = start();
  let source = TestPublisher::<i32>::probe();
  let f = Source::from_publisher(source).run_with(&head_option(), &mat).expect("the stream runs");
  mat.shutdown();

  let error = await_some("the materialized value", || f.value()).expect_err("the stream fails");
  assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "unexpected error: {error:?}");
}
