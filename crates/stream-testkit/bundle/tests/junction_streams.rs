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

//! What the junction specs share: sources and sinks of a `GraphDsl`, and the publishers and probe
//! methods of `StreamTestKit.scala` that the testkit does not have.

use std::{error::Error, fmt, sync::Arc};

use fraktor_stream_kernel::kernel::{
  boundary::{Publisher, Subscriber, Subscription},
  dsl::{RunnableGraph, Sink, Source},
  error::StreamError,
  graph_ops::GraphDsl,
  shape::{Inlet, Outlet},
};
use fraktor_stream_testkit::testkit::{PublisherEvent, TestPublisher, TestSubscriber};

use super::stream_system::StreamSystem;

/// `source ~> inlet`.
pub(crate) fn connect_source<T: Send + 'static>(b: &mut GraphDsl, source: &Source<T>, inlet: Inlet<T>) {
  let (outlet, mat) = source.graph().add_to(b).expect("the source joins the graph");
  b.discard(mat).expect("the source belongs to the graph");
  b.connect(outlet, inlet).expect("the inlet is free");
}

/// `Source.fromPublisher(publisher) ~> inlet`.
pub(crate) fn connect_publisher<T: Send + 'static>(
  b: &mut GraphDsl,
  publisher: Arc<dyn Publisher<T>>,
  inlet: Inlet<T>,
) {
  connect_source(b, &Source::from_publisher(publisher), inlet);
}

/// `outlet ~> Sink.fromSubscriber(probe)`.
pub(crate) fn connect_probe<T: Send + 'static>(b: &mut GraphDsl, outlet: Outlet<T>, probe: &Arc<TestSubscriber<T>>) {
  let (inlet, mat) = Sink::from_subscriber(probe.clone()).graph().add_to(b).expect("the sink joins the graph");
  b.discard(mat).expect("the sink belongs to the graph");
  b.connect(outlet, inlet).expect("the outlet is free");
}

/// `RunnableGraph.fromGraph(...).run()`.
pub(crate) fn run_closed(b: GraphDsl, mat: &StreamSystem) {
  RunnableGraph::from_graph(b.build_closed().expect("the graph is closed")).run(mat).expect("the stream runs");
}

/// `expectCancellation`: skips the events before the cancellation (`StreamTestKit.scala:1121-1124`).
pub(crate) fn expect_cancellation<T: Send + 'static>(publisher: &TestPublisher<T>) {
  while publisher.expect_event() != PublisherEvent::CancelSubscription {}
}

/// `expectSubscriptionAndComplete()`, which signals a demand of 1 (`StreamTestKit.scala:689-707`).
pub(crate) fn expect_subscription_and_complete<T: Send + 'static>(probe: &TestSubscriber<T>) {
  probe.expect_subscription().request(1).expect("request");
  probe.expect_complete();
}

/// `expectSubscriptionAndError(cause)`, which signals a demand of 1 (`StreamTestKit.scala:663-679`).
pub(crate) fn expect_subscription_and_error<T: Send + 'static>(probe: &TestSubscriber<T>, cause: &StreamError) {
  probe.expect_subscription().request(1).expect("request");
  let error = probe.expect_error();
  assert!(error.same_instance(cause), "expected {cause}, got {error}");
}

/// The publishers without elements of `StreamTestKit.scala:55-80`.
#[derive(Clone)]
pub(crate) enum EndingPublisher {
  /// `TestPublisher.empty` and `TestPublisher.error`: end right after the subscription
  /// (`CompletedPublishers.scala:24-55`).
  Immediate(Option<StreamError>),
  /// `TestPublisher.lazyEmpty` and `TestPublisher.lazyError`: end on a request
  /// (`StreamTestKit.scala:1100-1108`).
  OnRequest(Option<StreamError>),
}

fn end<T>(subscriber: &dyn Subscriber<T>, error: Option<&StreamError>) -> Result<(), StreamError> {
  match error {
    | Some(error) => subscriber.on_error(error.clone()),
    | None => subscriber.on_complete(),
  }
}

/// `CancelledSubscription`.
struct IgnoredSubscription;

impl Subscription for IgnoredSubscription {
  fn request(&self, _: i64) -> Result<(), StreamError> {
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

/// `CompletedSubscription` and `FailedSubscription`.
struct EndOnRequest<T> {
  subscriber: Arc<dyn Subscriber<T>>,
  error: Option<StreamError>,
}

impl<T: Send + 'static> Subscription for EndOnRequest<T> {
  fn request(&self, _: i64) -> Result<(), StreamError> {
    end(&*self.subscriber, self.error.as_ref())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

impl<T: Send + 'static> Publisher<T> for EndingPublisher {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError> {
    match self {
      | Self::Immediate(error) => {
        subscriber.on_subscribe(Arc::new(IgnoredSubscription))?;
        end(&*subscriber, error.as_ref())
      },
      | Self::OnRequest(error) => {
        subscriber.on_subscribe(Arc::new(EndOnRequest { subscriber: subscriber.clone(), error: error.clone() }))
      },
    }
  }
}

/// `java.lang.ArithmeticException` with the message of an integer division by zero.
#[derive(Debug)]
pub(crate) struct ArithmeticError;

impl fmt::Display for ArithmeticError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("/ by zero")
  }
}

impl Error for ArithmeticError {}

impl ArithmeticError {
  /// `dividend / divisor`, which throws in Scala.
  pub(crate) fn divide(dividend: i32, divisor: i32) -> Result<i32, Self> {
    dividend.checked_div(divisor).ok_or(Self)
  }

  /// `case a: java.lang.ArithmeticException => a.getMessage should be("/ by zero")`.
  pub(crate) fn assert_is(error: &StreamError) {
    let message = error.downcast_ref::<Self>().map(ToString::to_string);
    assert_eq!(message.as_deref(), Some("/ by zero"), "unexpected error: {error}");
  }
}
