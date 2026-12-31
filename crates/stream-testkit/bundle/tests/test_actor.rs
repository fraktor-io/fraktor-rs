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

//! The `testActor` of the cases in which the callback of a sink's future tells it the end of the stream.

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

use fraktor_stream_kernel::kernel::{dsl::Source, error::StreamError, operators::sink::SinkCompletion};
use fraktor_stream_testkit::testkit::TestPublisher;

use super::stream_test_kit_spec::dilated;

#[derive(Debug)]
enum TestMessage<T> {
  Element(T),
  End(Result<(), StreamError>),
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
  pub(crate) fn tell_end(&self) -> impl Fn(Result<(), StreamError>) + Send + Sync + 'static {
    let sender = self.sender.clone();
    move |end| sender.send(TestMessage::End(end)).expect("the test actor lives")
  }

  /// `future.onComplete { testActor ! _ }`. A future that has already ended tells its end at once.
  pub(crate) fn tell_end_of(&self, future: SinkCompletion) -> TellEnd {
    let future = Arc::new(future);
    let callback = Arc::new(EndCallback { future: Arc::downgrade(&future), sender: self.sender.clone() });
    let end = TellEnd { future, callback: Waker::from(callback) };
    if end.poll().is_ready() {
      end.callback.wake_by_ref();
    }
    end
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
    let message = self.messages.recv_timeout(dilated(Duration::from_millis(100)));
    assert!(matches!(message, Err(RecvTimeoutError::Timeout)), "{message:?}");
  }
}

/// A future whose callback tells the [`TestActor`] its end. The callback is lost when this value is dropped.
#[must_use]
pub(crate) struct TellEnd {
  future: Arc<SinkCompletion>,
  callback: Waker,
}

impl TellEnd {
  /// Polls the future, which registers the callback the first time.
  fn poll(&self) -> Poll<Result<(), StreamError>> {
    let mut future = (*self.future).clone();
    Pin::new(&mut future).poll(&mut Context::from_waker(&self.callback))
  }

  #[track_caller]
  pub(crate) fn expect_pending(&self) {
    let end = self.poll();
    assert!(end.is_pending(), "the future ended before its upstream: {end:?}");
  }
}

/// The callback as the waker of `future`.
///
/// It runs inside the call that ends `future`, so the end reaches the [`TestActor`] in its real order. The
/// future keeps its waker, so the waker holds the future only weakly.
struct EndCallback<T> {
  future: Weak<SinkCompletion>,
  sender: Sender<TestMessage<T>>,
}

impl<T: fmt::Debug + Send + 'static> Wake for EndCallback<T> {
  fn wake(self: Arc<Self>) {
    let Some(future) = self.future.upgrade() else { return };
    let message = future.value().map_or(TestMessage::WokenTooEarly, TestMessage::End);
    self.sender.send(message).expect("the test actor lives");
  }
}
