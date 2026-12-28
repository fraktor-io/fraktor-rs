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

//! Single-subscriber cases from Pekko's FlowFromFutureSpec.scala.
//!
//! The two cases with several subscribers (`:79-110`) are not ported: `Sink::as_publisher` has no fanout yet.

extern crate fraktor_actor;

use std::future::ready;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::Publisher,
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::{GraphFragment, GraphStage},
  operators::{lazy_future_unfold::FutureSource, SourceStage},
  shape::Outlet,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, TestPromise, TestSubscriber};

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

fn subscribe(promise: &TestPromise<i32>) -> LinearStreamProbe<(), i32> {
  let sender = promise.clone();
  let source = FutureSource::new(move || sender.future());
  LinearStreamProbe::from_source_stage(&source, vec![], &Attributes::none()).0
}

/// A Flow based on a Future must: produce one element from already successful Future (`FlowFromFutureSpec.scala:30-38`).
#[test]
fn already_successful_future_waits_for_demand() {
  let promise = TestPromise::new();
  promise.success(1);
  subscribe(&promise).expect_no_message().request_next(1).expect_complete();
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
  let promise = TestPromise::new();
  let error = StreamError::from_message("failed");
  promise.failure(error.clone());
  assert!(subscribe(&promise).expect_error().same_instance(&error));
}

/// A Flow based on a Future must: produce one element when Future is completed (`FlowFromFutureSpec.scala:54-65`).
#[test]
fn requested_element_arrives_only_when_the_future_completes() {
  let promise = TestPromise::new();
  let mut probe = subscribe(&promise);
  probe.request(1).expect_no_message();
  promise.success(1);
  probe.expect_next(1).expect_complete().expect_no_message();
}

/// A Flow based on a Future must: produce one element when Future is completed but not before request
/// (`FlowFromFutureSpec.scala:67-77`).
#[test]
fn resolved_element_waits_for_the_first_request() {
  let promise = TestPromise::new();
  let mut probe = subscribe(&promise);
  promise.success(1);
  probe.expect_no_message().request_next(1).expect_complete();
}

#[test]
fn failure_after_materialization_needs_no_request() {
  let promise = TestPromise::new();
  let mut probe = subscribe(&promise);
  let error = StreamError::from_message("late");
  promise.failure(error.clone());
  assert!(probe.expect_error().same_instance(&error));
}

#[test]
fn cancellation_discards_late_success() {
  let promise = TestPromise::new();
  let mut probe = subscribe(&promise);
  probe.request(1).cancel(None);
  promise.success(1);
  probe.expect_no_message();
}
