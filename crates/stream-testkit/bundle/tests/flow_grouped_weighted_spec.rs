// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowGroupedWeightedSpec.scala`.

extern crate fraktor_actor;

use std::{fmt::Display, time::Duration};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  graph_ops::GraphFlow,
  io::IllegalArgumentError,
  operators::windowing::GroupedWeightedStage,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSubscriber};

use super::{scaladsl_window::expect_no_message_for, stage_blueprint::await_seq, stream_system::StreamSystem};

const SHORT: Duration = Duration::from_millis(50);

fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// `groupedWeighted(minWeight)(costFn)`.
pub(crate) fn grouped_weighted<T: Display + Send + 'static>(
  min_weight: i64,
  cost: impl Fn(&T) -> i64 + Send + Sync + 'static,
) -> Result<Flow<T, Vec<T>, NotUsed>, IllegalArgumentError> {
  Ok(Flow::from_graph(GraphFlow::from_flow_stage(GroupedWeightedStage::try_new(min_weight, cost)?)))
}

/// `Await.result(Source(input).groupedWeighted(minWeight)(costFn).runWith(Sink.seq), remainingOrDefault)`.
fn groups<T: Clone + Display + Send + Sync + 'static>(
  input: Vec<T>,
  min_weight: i64,
  cost: impl Fn(&T) -> i64 + Send + Sync + 'static,
) -> Vec<Vec<T>> {
  let grouping = grouped_weighted(min_weight, cost).expect("a positive minimum");
  let mat = stream_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || await_seq(&Source::from_vec(input).via(grouping), &mat))
}

/// `FlowGroupedWeightedSpec.scala:29-35`.
#[test]
fn produce_no_group_when_source_is_empty() {
  assert_eq!(groups(Vec::<i32>::new(), 1, |_| 999_999), Vec::<Vec<i32>>::new());
}

/// `FlowGroupedWeightedSpec.scala:37-44`.
#[test]
fn always_exhaust_a_source_into_a_single_group_if_cost_is_0() {
  let input: Vec<i32> = (1..=15).collect();
  assert_eq!(groups(input.clone(), 1, |_| 0), [input]);
}

/// `FlowGroupedWeightedSpec.scala:46-53`.
#[test]
fn exhaust_source_into_one_group_if_min_weight_equals_the_accumulated_cost_of_the_source() {
  let input: Vec<i32> = (1..=16).collect();
  assert_eq!(groups(input.clone(), input.len() as i64, |_| 1), [input]);
}

/// `FlowGroupedWeightedSpec.scala:55-62`.
#[test]
fn exhaust_a_source_into_one_group_if_min_weight_is_greater_than_the_accumulated_cost_of_source() {
  let input = vec!["this", "is", "some", "string"];
  assert_eq!(groups(input.clone(), i64::MAX, |e| e.len() as i64), [input]);
}

/// `FlowGroupedWeightedSpec.scala:64-71`.
#[test]
fn emit_a_group_each_time_the_grouped_weight_is_greater_than_min_weight() {
  assert_eq!(groups(vec![1_i64, 2, 1, 2], 2, |e| *e), [[1, 2], [1, 2]]);
}

/// `FlowGroupedWeightedSpec.scala:73-84`.
#[test]
fn not_emit_group_when_grouped_weight_is_less_than_min_weight_and_upstream_has_not_completed() {
  let mat = stream_system();
  let (p, c) = (TestPublisher::<i32>::probe(), TestSubscriber::<Vec<i32>>::probe());
  // The cost 0 lets the stream accumulate elements until it completes.
  Source::from_publisher(p.clone())
    .via(grouped_weighted(10, |_| 0).expect("a positive minimum"))
    .to(Sink::from_subscriber(c.clone()))
    .run(&mat)
    .expect("the stream runs");
  p.send_next(1);
  c.expect_subscription().request(1).expect("request");
  expect_no_message_for(&c, SHORT);
  p.send_complete();
  let group = c.expect_next_with_timeout_pf(SHORT, |group| Some(group.clone()));
  assert_eq!(group, [1]);
  c.expect_complete();
}

/// `Source(1 to 5).groupedWeighted(minWeight)(_ => 1L)` throws, before there is a stream to run.
fn fail_during_stream_initialization(min_weight: i64) {
  let ex = grouped_weighted::<i32>(min_weight, |_| 1).err().expect("an IllegalArgumentError was expected");
  assert_eq!(ex.to_string(), "requirement failed: minWeight must be greater than 0");
}

/// `FlowGroupedWeightedSpec.scala:86-92`.
#[test]
fn fail_during_stream_initialization_when_min_weight_is_negative() {
  fail_during_stream_initialization(-1);
}

/// `FlowGroupedWeightedSpec.scala:94-100`.
#[test]
fn fail_during_stream_initialization_when_min_weight_is_0() {
  fail_during_stream_initialization(0);
}

/// `FlowGroupedWeightedSpec.scala:102-112`.
#[test]
fn fail_the_stage_when_cost_fn_has_a_negative_result() {
  let mat = stream_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let (p, c) = (TestPublisher::<i32>::probe(), TestSubscriber::<Vec<i32>>::probe());
    Source::from_publisher(p.clone())
      .via(grouped_weighted(1, |_| -1).expect("a positive minimum"))
      .to(Sink::from_subscriber(c.clone()))
      .run(&mat)
      .expect("the stream runs");
    c.expect_subscription().request(1).expect("request");
    expect_no_message_for(&c, SHORT);
    p.send_next(1);
    let error = c.expect_error();
    let expected = IllegalArgumentError::new("Negative weight [-1] for element [1] is not allowed");
    assert_eq!(error.downcast_ref::<IllegalArgumentError>(), Some(&expected), "{error}");
  });
}
