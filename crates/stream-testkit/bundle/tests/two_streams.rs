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

//! `TwoStreamsSetup.scala` and `BaseTwoStreamsSetup.scala` of the stream testkit (Pekko v2.0.0): two streams of
//! numbers that enter a junction, for the specs that run it with a materializer.

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::Publisher,
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::GraphDsl,
  shape::{Inlet, Outlet},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSubscriber};

use super::{
  junction_streams::{
    connect_probe, connect_publisher, expect_subscription_and_complete, expect_subscription_and_error, run_closed,
    EndingPublisher,
  },
  stream_system::StreamSystem,
};

/// `Fixture`: the two inlets and the outlet of a junction (`TwoStreamsSetup.scala:24-28`).
pub(crate) type Fixture<O> = fn(&mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<O>);

/// The input buffer of `BaseTwoStreamsSetup.scala:26-29`.
pub(crate) fn materializer() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 2).expect("a valid buffer"))
}

/// The publishers of `BaseTwoStreamsSetup.scala:31-45`, with the error that the failing ones share.
pub(crate) struct TwoStreams<O> {
  mat: StreamSystem,
  test_exception: StreamError,
  fixture: Fixture<O>,
}

impl<O: Send + 'static> TwoStreams<O> {
  /// `in assertAllStagesStopped { ... }`.
  pub(crate) fn assert_all_stages_stopped(fixture: Fixture<O>, block: impl FnOnce(&Self)) {
    let streams = Self { mat: materializer(), test_exception: StreamError::from_message("test"), fixture };
    StreamTestKit::assert_all_stages_stopped(&streams.mat, || block(&streams));
  }

  /// `TwoStreamsSetup.setup` (`TwoStreamsSetup.scala:32-47`).
  fn setup(&self, p1: Arc<dyn Publisher<i32>>, p2: Arc<dyn Publisher<i32>>) -> Arc<TestSubscriber<O>> {
    let subscriber = TestSubscriber::probe();
    let mut b = GraphDsl::new();
    let (left, right, out) = (self.fixture)(&mut b);
    connect_publisher(&mut b, p1, left);
    connect_publisher(&mut b, p2, right);
    connect_probe(&mut b, out, &subscriber);
    run_closed(b, &self.mat);
    subscriber
  }

  pub(crate) fn failed(&self) -> Arc<dyn Publisher<i32>> {
    Arc::new(EndingPublisher::Immediate(Some(self.test_exception.clone())))
  }

  pub(crate) fn soon_to_fail(&self) -> Arc<dyn Publisher<i32>> {
    Arc::new(EndingPublisher::OnRequest(Some(self.test_exception.clone())))
  }

  pub(crate) fn one_to_four(&self) -> Arc<dyn Publisher<i32>> {
    Source::from_vec(vec![1, 2, 3, 4]).run_with(&Sink::as_publisher(false), &self.mat).expect("the stream runs")
  }

  pub(crate) fn expect_complete(&self, p1: Arc<dyn Publisher<i32>>, p2: Arc<dyn Publisher<i32>>) {
    expect_subscription_and_complete(&self.setup(p1, p2));
  }

  pub(crate) fn expect_error(&self, p1: Arc<dyn Publisher<i32>>, p2: Arc<dyn Publisher<i32>>) {
    expect_subscription_and_error(&self.setup(p1, p2), &self.test_exception);
  }
}

pub(crate) fn completed() -> Arc<dyn Publisher<i32>> {
  Arc::new(EndingPublisher::Immediate(None))
}

pub(crate) fn soon_to_complete() -> Arc<dyn Publisher<i32>> {
  Arc::new(EndingPublisher::OnRequest(None))
}
