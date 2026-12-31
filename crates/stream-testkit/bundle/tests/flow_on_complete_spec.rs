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

//! Port of `stream-tests/.../scaladsl/FlowOnCompleteSpec.scala` (#1889).

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  future::Future,
  pin::Pin,
  sync::{
    mpsc::{channel, Receiver, RecvTimeoutError, Sender},
    Arc, Weak,
  },
  task::{Context, Poll, Wake, Waker},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::{AbruptTerminationError, StreamError},
  operators::sink::SinkCompletion,
};
use fraktor_stream_testkit::testkit::TestPublisher;

use super::{stream_system::StreamSystem, stream_test_kit_spec::dilated};

#[derive(Debug)]
struct RuntimeError(&'static str);

impl fmt::Display for RuntimeError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for RuntimeError {}

#[derive(Debug)]
enum TestMessage {
  Text(String),
  End(Result<(), StreamError>),
  /// The waker of a future that has not ended was woken.
  WokenTooEarly,
}

/// `onCompleteProbe`.
struct TestProbe {
  sender: Sender<TestMessage>,
  messages: Receiver<TestMessage>,
}

impl TestProbe {
  fn new() -> Self {
    let (sender, messages) = channel();
    Self { sender, messages }
  }

  /// `onCompleteProbe.ref ! message`.
  fn tell(&self) -> impl Fn(TestMessage) + Send + Sync + 'static {
    let sender = self.sender.clone();
    move |message| sender.send(message).expect("the probe lives")
  }

  /// `Source.fromPublisher(p).to(Sink.onComplete[Int](onCompleteProbe.ref ! _)).run()(mat)`.
  fn run_on_complete(&self, mat: &StreamSystem) -> Arc<TestPublisher<i32>> {
    let p = TestPublisher::<i32>::manual_probe();
    let tell = self.tell();
    let sink = Sink::on_complete(move |end| tell(TestMessage::End(end)));
    Source::from_publisher(p.clone()).to(sink).run(mat).expect("the stream runs");
    p.expect_subscription();
    p.expect_request();
    p
  }

  fn expect_message(&self) -> TestMessage {
    self.messages.recv_timeout(dilated(Duration::from_secs(3))).expect("a message")
  }

  fn expect_text(&self, expected: &str) {
    let message = self.expect_message();
    assert!(matches!(&message, TestMessage::Text(text) if text == expected), "{message:?}");
  }

  fn expect_success(&self) {
    let message = self.expect_message();
    assert!(matches!(message, TestMessage::End(Ok(()))), "{message:?}");
  }

  fn expect_failure(&self) -> StreamError {
    match self.expect_message() {
      | TestMessage::End(Err(error)) => error,
      | other => panic!("expected a failure, got {other:?}"),
    }
  }

  /// `expectNoMessage(100.millis)`.
  fn expect_no_message(&self) {
    let message = self.messages.recv_timeout(dilated(Duration::from_millis(100)));
    assert!(matches!(message, Err(RecvTimeoutError::Timeout)), "{message:?}");
  }
}

/// The callback of `future.onComplete { onCompleteProbe.ref ! _ }`, as the waker of `future`.
///
/// It runs inside the call that ends `future`, so the probe receives the end in its real order. The future
/// keeps its waker, so the waker holds the future only weakly.
struct TellEnd {
  future: Weak<SinkCompletion>,
  sender: Sender<TestMessage>,
}

impl Wake for TellEnd {
  fn wake(self: Arc<Self>) {
    let Some(future) = self.future.upgrade() else { return };
    let message = future.value().map_or(TestMessage::WokenTooEarly, TestMessage::End);
    self.sender.send(message).expect("the probe lives");
  }
}

/// `FlowOnCompleteSpec.scala:69-84`: a stream whose `map`, `foreach` and future all tell the probe.
struct TransformAndForeach {
  probe: TestProbe,
  p: Arc<TestPublisher<i32>>,
  future: Arc<SinkCompletion>,
  on_complete: Waker,
  _mat: StreamSystem,
}

impl TransformAndForeach {
  /// Runs the stream and registers the callback of the future before the publisher sends anything.
  fn run() -> Self {
    let (mat, probe) = (StreamSystem::start(), TestProbe::new());
    let p = TestPublisher::<i32>::manual_probe();
    let (map, foreach) = (probe.tell(), probe.tell());
    let mapped = Source::from_publisher(p.clone()).via(Flow::from_function(move |x| {
      map(TestMessage::Text(format!("map-{x}")));
      x
    }));
    let sink = Sink::foreach(move |x| foreach(TestMessage::Text(format!("foreach-{x}"))));
    let future = Arc::new(mapped.run_with(&sink, &mat).expect("the stream runs"));
    let on_complete = Waker::from(Arc::new(TellEnd { future: Arc::downgrade(&future), sender: probe.sender.clone() }));
    let stream = Self { probe, p, future, on_complete, _mat: mat };
    stream.expect_pending();
    stream.p.expect_subscription();
    stream.p.expect_request();
    stream
  }

  /// Polls the future, which registers its callback the first time.
  fn expect_pending(&self) {
    let mut future = (*self.future).clone();
    let end = Pin::new(&mut future).poll(&mut Context::from_waker(&self.on_complete));
    assert!(matches!(end, Poll::Pending), "the future ended before its upstream: {end:?}");
  }
}

/// `FlowOnCompleteSpec.scala:33-43`.
#[test]
fn invoke_callback_on_normal_completion() {
  let (mat, probe) = (StreamSystem::start(), TestProbe::new());
  let p = probe.run_on_complete(&mat);
  p.send_next(42);
  probe.expect_no_message();
  p.send_complete();
  probe.expect_success();
}

/// `FlowOnCompleteSpec.scala:45-55`.
#[test]
fn yield_the_first_error() {
  let (mat, probe) = (StreamSystem::start(), TestProbe::new());
  let p = probe.run_on_complete(&mat);
  let ex = StreamError::from_error(RuntimeError("ex"));
  p.send_error(ex.clone());
  let error = probe.expect_failure();
  assert!(error.same_instance(&ex), "unexpected error: {error}");
  probe.expect_no_message();
}

/// `FlowOnCompleteSpec.scala:57-66`.
#[test]
fn invoke_callback_for_an_empty_stream() {
  let (mat, probe) = (StreamSystem::start(), TestProbe::new());
  let p = probe.run_on_complete(&mat);
  p.send_complete();
  probe.expect_success();
  probe.expect_no_message();
}

/// `FlowOnCompleteSpec.scala:68-90`.
#[test]
fn invoke_callback_after_transform_and_foreach_steps() {
  // The future stays pending until the upstream completes.
  let stream = TransformAndForeach::run();
  stream.probe.expect_no_message();
  stream.p.send_next(42);
  stream.probe.expect_text("map-42");
  stream.probe.expect_text("foreach-42");
  stream.probe.expect_no_message();
  stream.expect_pending();
  stream.p.send_complete();
  stream.probe.expect_success();

  // As in Pekko, the upstream completes without waiting for the steps of its element.
  let stream = TransformAndForeach::run();
  stream.p.send_next(42);
  stream.p.send_complete();
  stream.probe.expect_text("map-42");
  stream.probe.expect_text("foreach-42");
  stream.probe.expect_success();
}

/// `FlowOnCompleteSpec.scala:92-103`.
#[test]
fn yield_error_on_abrupt_termination() {
  let (mat, probe) = (StreamSystem::start(), TestProbe::new());
  let _p = probe.run_on_complete(&mat);
  mat.shutdown();
  let error = probe.expect_failure();
  // The input boundary fails first (`ActorGraphInterpreter.scala:887-906`), so the stage gets its error.
  assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "unexpected error: {error}");
  probe.expect_no_message();
}
