// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0 `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala`.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{Publisher, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::StreamError,
  substream::SplitStage,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSubscriber};

use crate::{
  flow_switch_spec::expect_cancellation, scaladsl_split::lift, stage_blueprint::await_some, stream_system::StreamSystem,
};

/// `testException` (`FlowConcatAllSpec.scala:30`).
#[derive(Debug)]
struct TestError;

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("test")
  }
}

impl Error for TestError {}

fn test_error() -> StreamError {
  StreamError::from_error(TestError)
}

/// `subscriber.expectError(testException)`: `Exception` has no `equals` of its own, so the comparison of
/// `OnError(cause)` accepts the injected instance only (`StreamTestKit.scala:388,624-627`).
fn expect_test_error(subscriber: &TestSubscriber<i32>, expected: &StreamError) {
  let error = subscriber.expect_error();
  assert!(error.same_instance(expected), "expected the injected instance of {expected:?}, got {error:?}");
  assert!(error.downcast_ref::<TestError>().is_some(), "{error:?}");
}

/// The settings of the spec (`FlowConcatAllSpec.scala:23-26`).
fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 2).expect("a valid input buffer"))
}

fn range(from: i32, to: i32) -> Source<i32> {
  Source::from_vec((from..=to).collect())
}

/// `TestPublisher.manualProbe[Int](autoOnSubscribe = false)`: the subscriber waits for `send_on_subscribe`
/// (`StreamTestKit.scala:117-140,1130`).
#[derive(Default)]
struct LatePublisher(Mutex<Option<Arc<dyn Subscriber<i32>>>>);

impl Publisher<i32> for LatePublisher {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    *self.0.lock().expect("subscriber") = Some(subscriber);
    Ok(())
  }
}

impl LatePublisher {
  fn expect_subscription(&self) -> Arc<dyn Subscriber<i32>> {
    await_some("the subscription", || self.0.lock().expect("subscriber").take())
  }
}

/// `subUpstream.sendOnSubscribe()`. The probe that it returns sees what the subscriber does then.
fn send_on_subscribe(subscriber: Arc<dyn Subscriber<i32>>) -> Arc<TestPublisher<i32>> {
  let probe = TestPublisher::manual_probe();
  probe.subscribe(subscriber).expect("subscribe");
  probe
}

/// `Source.fromPublisher(publisher).flatMapConcat(...).to(Sink.fromSubscriber(subscriber)).run()` with a
/// receiver that has asked for 1000 elements.
struct Running {
  system: StreamSystem,
  upstream: Arc<TestPublisher<Source<i32>>>,
  subscriber: Arc<TestSubscriber<i32>>,
  downstream: Arc<dyn Subscription>,
}

impl Running {
  fn start(flatten: impl FnOnce(Source<Source<i32>>) -> Source<i32>) -> Self {
    let system = stream_system();
    let (upstream, subscriber) = (TestPublisher::manual_probe(), TestSubscriber::manual_probe());
    let sink = Sink::from_subscriber(subscriber.clone());
    flatten(Source::from_publisher(upstream.clone())).to(sink).run(&system).expect("the stream runs");
    upstream.expect_subscription();
    let downstream = subscriber.expect_subscription();
    downstream.request(1000).expect("request");
    Self { system, upstream, subscriber, downstream }
  }

  fn send(&self, substream: Arc<dyn Publisher<i32>>) {
    self.upstream.expect_request();
    self.upstream.send_next(Source::from_publisher(substream));
  }

  /// Sends a substream and waits until the stream has subscribed to it.
  fn open_substream(&self) -> Arc<TestPublisher<i32>> {
    let substream = TestPublisher::manual_probe();
    self.send(substream.clone());
    substream.expect_subscription();
    substream
  }

  /// Sends a substream that has not answered the subscription yet.
  fn opening_substream(&self) -> Arc<dyn Subscriber<i32>> {
    let substream = Arc::new(LatePublisher::default());
    self.send(substream.clone());
    substream.expect_subscription()
  }

  fn assert_all_stages_stopped(&self) {
    StreamTestKit::assert_all_stages_stopped(&self.system, || ());
  }
}

/// `flatMapConcat(identity)`.
fn concat_all(sources: Source<Source<i32>>) -> Source<i32> {
  sources.flat_map_concat(|source| source)
}

/// `FlowConcatAllSpec.scala:32-49`.
#[test]
fn work_in_the_happy_case() {
  let system = stream_system();
  let main = Source::from_vec(vec![
    range(1, 2),
    Source::from_vec(Vec::new()),
    Source::from_vec(vec![3]),
    range(4, 6),
    range(7, 10),
  ]);
  let subscriber = TestSubscriber::manual_probe();
  concat_all(main).to(Sink::from_subscriber(subscriber.clone())).run(&system).expect("the stream runs");
  let subscription = subscriber.expect_subscription();
  subscription.request(10).expect("request");
  for i in 1..=10 {
    subscriber.expect_next(i);
  }
  subscription.request(1).expect("request");
  subscriber.expect_complete();
  StreamTestKit::assert_all_stages_stopped(&system, || ());
}

/// `FlowConcatAllSpec.scala:51-66`.
#[test]
fn work_together_with_split_when() {
  let system = stream_system();
  let subscriber = TestSubscriber::probe();
  concat_all(lift(range(1, 10), SplitStage::when(|element| Ok(element % 2 == 0))))
    .to(Sink::from_subscriber(subscriber.clone()))
    .run(&system)
    .expect("the stream runs");
  for i in 1..=10 {
    subscriber.request(1).expect_next(i);
  }
  subscriber.request(1).expect_complete();
  StreamTestKit::assert_all_stages_stopped(&system, || ());
}

/// `FlowConcatAllSpec.scala:68-90`.
#[test]
fn on_error_on_master_stream_cancel_the_current_open_substream_and_signal_error() {
  let stream = Running::start(concat_all);
  let substream = stream.open_substream();
  let expected = test_error();
  stream.upstream.send_error(expected.clone());
  expect_test_error(&stream.subscriber, &expected);
  expect_cancellation(&substream);
  stream.assert_all_stages_stopped();
}

/// `FlowConcatAllSpec.scala:92-117`.
#[test]
fn on_error_on_master_stream_cancel_the_currently_opening_substream_and_signal_error() {
  let stream = Running::start(concat_all);
  let opening = stream.opening_substream();
  let expected = test_error();
  stream.upstream.send_error(expected.clone());
  let substream = send_on_subscribe(opening);
  expect_test_error(&stream.subscriber, &expected);
  expect_cancellation(&substream);
  stream.assert_all_stages_stopped();
}

/// `FlowConcatAllSpec.scala:119-134`.
#[test]
fn on_error_on_opening_substream_cancel_the_master_stream_and_signal_error() {
  let expected = test_error();
  let thrown = expected.clone();
  let stream =
    Running::start(|sources| sources.try_flat_map_concat(move |_| Err::<Source<i32>, StreamError>(thrown.clone())));
  stream.send(TestPublisher::manual_probe());
  expect_test_error(&stream.subscriber, &expected);
  expect_cancellation(&stream.upstream);
  stream.assert_all_stages_stopped();
}

/// `FlowConcatAllSpec.scala:136-158`.
#[test]
fn on_error_on_open_substream_cancel_the_master_stream_and_signal_error() {
  let stream = Running::start(concat_all);
  let substream = stream.open_substream();
  let expected = test_error();
  substream.send_error(expected.clone());
  expect_test_error(&stream.subscriber, &expected);
  expect_cancellation(&stream.upstream);
  stream.assert_all_stages_stopped();
}

/// `FlowConcatAllSpec.scala:160-183`.
#[test]
fn on_cancellation_cancel_the_current_open_substream_and_the_master_stream() {
  let stream = Running::start(concat_all);
  let substream = stream.open_substream();
  stream.downstream.cancel().expect("cancel");
  expect_cancellation(&substream);
  expect_cancellation(&stream.upstream);
  stream.assert_all_stages_stopped();
}

/// `FlowConcatAllSpec.scala:185-210`.
#[test]
fn on_cancellation_cancel_the_currently_opening_substream_and_the_master_stream() {
  let stream = Running::start(concat_all);
  let opening = stream.opening_substream();
  stream.downstream.cancel().expect("cancel");
  let substream = send_on_subscribe(opening);
  expect_cancellation(&substream);
  expect_cancellation(&stream.upstream);
  stream.assert_all_stages_stopped();
}

/// `FlowConcatAllSpec.scala:212-227`.
#[test]
fn pass_along_early_cancellation() {
  let system = stream_system();
  let (up, down) = (TestPublisher::<Source<i32>>::manual_probe(), TestSubscriber::manual_probe());
  let flow_subscriber = Source::as_subscriber()
    .flat_map_concat(|source: Source<i32>| source)
    .to(Sink::from_subscriber(down.clone()))
    .run(&system)
    .expect("the stream runs");
  let downstream = down.expect_subscription();
  downstream.cancel().expect("cancel");
  up.subscribe(flow_subscriber).expect("subscribe");
  up.expect_subscription();
  expect_cancellation(&up);
  StreamTestKit::assert_all_stages_stopped(&system, || ());
}
