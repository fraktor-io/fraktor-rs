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

//! The callback of a stream's future (`future.onComplete`), and the `testActor` that it tells the end of the stream.

use std::{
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
  dsl::Source, error::StreamError, flow_control::monitor::WatchTerminationFuture, operators::sink::SinkCompletion,
};
use fraktor_stream_testkit::testkit::TestPublisher;

use super::stream_test_kit_spec::dilated;

/// `Try[Done]`.
pub(crate) type End = Result<(), StreamError>;

/// A `Future[Done]` that a stream materializes.
pub(crate) trait FutureDone: Future<Output = End> + Clone + Unpin + Send + Sync + 'static {
  /// `Future.value`.
  fn end(&self) -> Option<End>;
}

impl FutureDone for SinkCompletion {
  fn end(&self) -> Option<End> {
    self.value()
  }
}

impl FutureDone for WatchTerminationFuture {
  fn end(&self) -> Option<End> {
    self.value()
  }
}

#[derive(Debug)]
enum TestMessage<T> {
  Element(T),
  End(End),
  /// The waker of a future that has not ended was woken.
  WokenTooEarly,
}

/// `testActor`: one channel, which keeps the order in which the elements and the end were sent.
pub(crate) struct TestActor<T> {
  sender: Sender<TestMessage<T>>,
  messages: Receiver<TestMessage<T>>,
}

impl<T: fmt::Debug + PartialEq + Send + 'static> TestActor<T> {
  pub(crate) fn new() -> Self {
    let (sender, messages) = channel();
    Self { sender, messages }
  }

  /// `testActor ! _`.
  pub(crate) fn tell_element(&self) -> impl Fn(T) + Send + Sync + 'static {
    let sender = self.sender.clone();
    move |element| sender.send(TestMessage::Element(element)).expect("the test actor lives")
  }

  /// `testActor ! _` for the end of a stream.
  pub(crate) fn tell_end(&self) -> impl Fn(End) + Send + Sync + 'static {
    let sender = self.sender.clone();
    move |end| sender.send(TestMessage::End(end)).expect("the test actor lives")
  }

  /// `future.onComplete { testActor ! _ }` and `future.pipeTo(testActor)`.
  pub(crate) fn tell_end_of(&self, future: impl FutureDone) -> TellEnd {
    let sender = self.sender.clone();
    TellEnd::new(future, move |end| {
      sender.send(end.map_or(TestMessage::WokenTooEarly, TestMessage::End)).expect("the test actor lives");
    })
  }

  /// Runs a stream from a publisher, and registers the callback of its future before the publisher sends
  /// anything. So only the waker of the future can tell the end.
  pub(crate) fn run_from_publisher<In: Send + 'static>(
    &self,
    run: impl FnOnce(&Source<In>) -> SinkCompletion,
  ) -> (Arc<TestPublisher<In>>, TellEnd) {
    let p = TestPublisher::manual_probe();
    let end = self.tell_end_of(run(&Source::from_publisher(p.clone())));
    p.expect_subscription();
    p.expect_request();
    end.expect_pending();
    (p, end)
  }

  #[track_caller]
  fn expect_message(&self) -> TestMessage<T> {
    self.messages.recv_timeout(dilated(Duration::from_secs(3))).expect("a message")
  }

  #[track_caller]
  pub(crate) fn expect_element(&self, expected: &T) {
    let message = self.expect_message();
    assert!(
      matches!(&message, TestMessage::Element(element) if element == expected),
      "expected {expected:?}, got {message:?}"
    );
  }

  #[track_caller]
  pub(crate) fn expect_success(&self) {
    let message = self.expect_message();
    assert!(matches!(message, TestMessage::End(Ok(()))), "{message:?}");
  }

  #[track_caller]
  pub(crate) fn expect_error(&self) -> StreamError {
    match self.expect_message() {
      | TestMessage::End(Err(error)) => error,
      | other => panic!("expected a failure, got {other:?}"),
    }
  }

  #[track_caller]
  pub(crate) fn expect_failure(&self, expected: &StreamError) {
    let error = self.expect_error();
    assert!(error.same_instance(expected), "expected {expected:?}, got {error:?}");
  }

  /// `expectNoMessage(100.millis)`.
  #[track_caller]
  pub(crate) fn expect_no_message(&self) {
    self.expect_no_message_for(dilated(Duration::from_millis(100)));
  }

  /// `expectNoMessage(during)`, where `during` is already dilated.
  #[track_caller]
  pub(crate) fn expect_no_message_for(&self, during: Duration) {
    let message = self.messages.recv_timeout(during);
    assert!(matches!(message, Err(RecvTimeoutError::Timeout)), "{message:?}");
  }
}

/// A future with a callback (`future.onComplete`). The callback is lost when this value is dropped.
#[must_use]
pub(crate) struct TellEnd {
  /// Polls the future, which registers the callback the first time.
  poll: Box<dyn Fn() -> Poll<End> + Send + Sync>,
}

impl TellEnd {
  /// Calls `tell` with the end of `future`, or with `None` if the future wakes its callback before it has ended.
  /// A future that has already ended tells its end at once.
  pub(crate) fn new(future: impl FutureDone, tell: impl Fn(Option<End>) + Send + Sync + 'static) -> Self {
    let future = Arc::new(future);
    let callback = Waker::from(Arc::new(EndCallback { future: Arc::downgrade(&future), tell }));
    let waker = callback.clone();
    let end = Self { poll: Box::new(move || Pin::new(&mut (*future).clone()).poll(&mut Context::from_waker(&waker))) };
    if (end.poll)().is_ready() {
      callback.wake();
    }
    end
  }

  #[track_caller]
  pub(crate) fn expect_pending(&self) {
    let end = (self.poll)();
    assert!(end.is_pending(), "the future ended before its upstream: {end:?}");
  }
}

/// The callback as the waker of `future`.
///
/// It runs inside the call that ends `future`, so `tell` gets the end in its real order. The future keeps its
/// waker, so the waker holds the future only weakly.
struct EndCallback<F, C> {
  future: Weak<F>,
  tell: C,
}

impl<F: FutureDone, C: Fn(Option<End>) + Send + Sync + 'static> Wake for EndCallback<F, C> {
  fn wake(self: Arc<Self>) {
    let Some(future) = self.future.upgrade() else { return };
    (self.tell)(future.end());
  }
}
