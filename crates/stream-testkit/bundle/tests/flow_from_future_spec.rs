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

//! Cases from Pekko's FlowFromFutureSpec.scala.

extern crate fraktor_actor;

use std::{future::ready, sync::Arc, time::Duration};

use fraktor_stream_kernel::kernel::{
  boundary::Publisher,
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::{GraphFragment, GraphStage},
  operators::{lazy_future_unfold::FutureSource, SourceStage},
  shape::Outlet,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{TestPromise, TestSink, TestSubscriber};

use super::stream_system::StreamSystem;

/// [`FutureSource`] as a stage of a graph, so that a [`Source`] can hold it.
///
/// Pekko's `Source.future` turns a future that has already failed into `Source.failed` (`Source.scala:610-615`).
/// A Rust future has no value to look at before it is polled, so here the stage finds the failure when it starts.
struct FutureStage(FutureSource<i32>);

impl GraphStage for FutureStage {
  type Shape = Outlet<i32>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(out_connections[0], cx)
  }
}

fn subscribe(promise: &TestPromise<i32>, mat: &StreamSystem) -> Arc<TestSubscriber<i32>> {
  let sender = promise.clone();
  let stage = FutureStage(FutureSource::new(move || sender.future()));
  let source = Source::from_graph(GraphFragment::from_stage(stage));
  let probe = source.run_with(&TestSink::probe(), mat).expect("the stream runs");
  probe.expect_subscription();
  probe
}

/// A Flow based on a Future must: produce one element from already successful Future (`FlowFromFutureSpec.scala:30-38`).
#[test]
fn already_successful_future_waits_for_demand() {
  let (promise, mat) = (TestPromise::new(), StreamSystem::start());
  promise.success(1);
  let probe = subscribe(&promise, &mat);
  assert!(probe.receive_within(Duration::from_millis(200)).is_empty());
  probe.request(1).expect_next(1).expect_complete();
}

/// A Flow based on a Future must: produce error from already failed Future (`FlowFromFutureSpec.scala:40-45`).
#[test]
fn already_failed_future_fails_the_subscriber_of_its_publisher() {
  let error = StreamError::from_message("test");
  let failed = error.clone();
  let stage = FutureStage(FutureSource::new(move || ready(Err(failed.clone()))));
  let source = Source::from_graph(GraphFragment::from_stage(stage));
  let mat = StreamSystem::start();
  let subscriber = TestSubscriber::manual_probe();

  let publisher = source.run_with(&Sink::as_publisher(false), &mat).expect("the stream runs");
  publisher.subscribe(subscriber.clone()).expect("subscribe");

  subscriber.expect_subscription();
  assert!(subscriber.expect_error().same_instance(&error));
}

/// A Flow based on a Future must: fails flow from already failed Future even no demands
/// (`FlowFromFutureSpec.scala:47-52`).
#[test]
fn already_failed_future_preserves_the_failure() {
  let (promise, mat) = (TestPromise::new(), StreamSystem::start());
  let error = StreamError::from_message("failed");
  promise.failure(error.clone());
  let probe = subscribe(&promise, &mat);
  assert!(probe.expect_error().same_instance(&error));
}

/// A Flow based on a Future must: produce one element when Future is completed (`FlowFromFutureSpec.scala:54-65`).
#[test]
fn requested_element_arrives_only_when_the_future_completes() {
  let (promise, mat) = (TestPromise::new(), StreamSystem::start());
  let probe = subscribe(&promise, &mat);
  probe.request(1);
  assert!(probe.receive_within(Duration::from_millis(200)).is_empty());
  promise.success(1);
  probe.expect_next(1).expect_complete();
  assert!(probe.receive_within(Duration::from_millis(200)).is_empty());
}

/// A Flow based on a Future must: produce one element when Future is completed but not before request
/// (`FlowFromFutureSpec.scala:67-77`).
#[test]
fn resolved_element_waits_for_the_first_request() {
  let (promise, mat) = (TestPromise::new(), StreamSystem::start());
  let probe = subscribe(&promise, &mat);
  promise.success(1);
  assert!(probe.receive_within(Duration::from_millis(200)).is_empty());
  probe.request(1).expect_next(1).expect_complete();
}

fn published(promise: &TestPromise<i32>, mat: &StreamSystem) -> Arc<dyn Publisher<i32>> {
  let sender = promise.clone();
  let stage = FutureStage(FutureSource::new(move || sender.future()));
  let source = Source::from_graph(GraphFragment::from_stage(stage));
  source.run_with(&Sink::as_publisher(true), mat).expect("the stream runs")
}

/// A Flow based on a Future must: produce elements with multiple subscribers (`FlowFromFutureSpec.scala:79-95`).
#[test]
fn every_subscriber_gets_the_element() {
  let (promise, mat) = (TestPromise::new(), StreamSystem::start());
  let publisher = published(&promise, &mat);
  let (c1, c2) = (TestSubscriber::manual_probe(), TestSubscriber::manual_probe());
  publisher.subscribe(c1.clone()).expect("subscribe");
  publisher.subscribe(c2.clone()).expect("subscribe");
  let (sub1, sub2) = (c1.expect_subscription(), c2.expect_subscription());
  sub1.request(1).expect("request");
  promise.success(1);
  sub2.request(2).expect("request");
  c1.expect_next(1);
  c2.expect_next(1);
  c1.expect_complete();
  c2.expect_complete();
}

/// A Flow based on a Future must: allow cancel before receiving element (`FlowFromFutureSpec.scala:97-110`).
#[test]
fn a_subscriber_can_cancel_before_the_element() {
  let (promise, mat) = (TestPromise::new(), StreamSystem::start());
  let publisher = published(&promise, &mat);
  let (keep_alive, c) = (TestSubscriber::manual_probe(), TestSubscriber::manual_probe());
  publisher.subscribe(keep_alive).expect("subscribe");
  publisher.subscribe(c.clone()).expect("subscribe");
  let sub = c.expect_subscription();
  sub.request(1).expect("request");
  sub.cancel().expect("cancel");
  assert!(c.receive_within(Duration::from_millis(500)).is_empty());
  promise.success(1);
  assert!(c.receive_within(Duration::from_millis(200)).is_empty());
}

#[test]
fn failure_after_materialization_needs_no_request() {
  let (promise, mat) = (TestPromise::new(), StreamSystem::start());
  let probe = subscribe(&promise, &mat);
  let error = StreamError::from_message("late");
  promise.failure(error.clone());
  assert!(probe.expect_error().same_instance(&error));
}

#[test]
fn cancellation_discards_late_success() {
  let (promise, mat) = (TestPromise::new(), StreamSystem::start());
  let probe = subscribe(&promise, &mat);
  probe.request(1).cancel();
  promise.success(1);
  assert!(probe.receive_within(Duration::from_millis(200)).is_empty());
}
