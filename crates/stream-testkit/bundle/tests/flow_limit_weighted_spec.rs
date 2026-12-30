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

//! Port of `stream-tests/.../scaladsl/FlowLimitWeightedSpec.scala`.

extern crate fraktor_actor;

use std::fmt;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::StreamLimitReachedError,
  graph_ops::GraphFragment,
  operators::{
    basic_sources_sinks::{HeadOptionSink, SinkValue},
    SinkStage,
  },
  shape::Inlet,
};
use fraktor_stream_testkit::testkit::StreamTestKit;

use super::{
  flow_grouped_weighted_spec::grouped_weighted,
  stage_blueprint::{await_result, await_some, head, StageBlueprint},
  stream_system::StreamSystem,
};

pub(crate) fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// `Sink.headOption`.
fn head_option<T: Send + 'static>() -> Sink<T, SinkValue<Option<T>>> {
  let stage = StageBlueprint::new(
    (1, 0),
    |stage| Inlet::new(stage, 0),
    |ins, _, cx| HeadOptionSink::<T>::new().create_logic_and_materialized_value(ins[0], cx),
  );
  Sink::from_graph(GraphFragment::from_stage(stage))
}

/// `limit.grouped(Integer.MAX_VALUE)`, where `grouped(n)` is `GroupedWeighted(n, oneLong)`
/// (`Flow.scala:1839-1840`).
fn grouped<T: Clone + fmt::Display + Send + Sync + 'static>(limit: Source<T>) -> Source<Vec<T>> {
  limit.via(grouped_weighted(i64::from(i32::MAX), |_| 1).expect("a positive size"))
}

/// `Await.result(limit.grouped(Integer.MAX_VALUE).runWith(Sink.head), remainingOrDefault)`.
pub(crate) fn limited<T: Clone + fmt::Display + Send + Sync + 'static>(limit: Source<T>) -> Vec<T> {
  let mat = stream_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    await_result(&grouped(limit).run_with(&head(), &mat).expect("the stream runs"))
  })
}

/// `Await.result(limit.grouped(Integer.MAX_VALUE).runWith(Sink.headOption), remainingOrDefault)`.
pub(crate) fn limited_empty(limit: Source<i32>) -> Option<Vec<i32>> {
  let mat = stream_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    await_result(&grouped(limit).run_with(&head_option(), &mat).expect("the stream runs"))
  })
}

/// `a[StreamLimitReachedException] shouldBe thrownBy` the `Await.result` of [`limited`]; the exception names `n`.
pub(crate) fn assert_limit_reached<T: Clone + fmt::Debug + fmt::Display + Send + Sync + 'static>(
  limit: Source<T>,
  n: i64,
) {
  let mat = stream_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let value = grouped(limit).run_with(&head(), &mat).expect("the stream runs");
    let error = await_some("the failure of the stream", || value.value()).expect_err("the stream must not succeed");
    assert_eq!(error.downcast_ref::<StreamLimitReachedError>(), Some(&StreamLimitReachedError::new(n)), "{error}");
  });
}

fn numbers(last: i32) -> Vec<i32> {
  (1..=last).collect()
}

/// `List("this", "is", "some", "string")`, whose lengths add up to 16.
fn words() -> Vec<&'static str> {
  vec!["this", "is", "some", "string"]
}

/// `Source(words).limitWeighted(n)(_.length)`.
fn weighted_words(n: i64) -> Source<&'static str> {
  Source::from_vec(words()).limit_weighted(n, |e| e.len() as i64)
}

/// Limit must: produce empty sequence regardless of cost when source is empty and n = 0
/// (`FlowLimitWeightedSpec.scala:28-35`).
#[test]
fn produce_empty_sequence_regardless_of_cost_when_source_is_empty_and_n_is_0() {
  assert_eq!(limited_empty(Source::from_vec(Vec::new()).limit_weighted(0, |_| 999_999)), None);
}

/// Limit must: always exhaust a source regardless of n (as long as n > 0) if cost is 0
/// (`FlowLimitWeightedSpec.scala:37-44`).
#[test]
fn always_exhaust_a_source_regardless_of_n_if_cost_is_0() {
  assert_eq!(limited(Source::from_vec(numbers(15)).limit_weighted(1, |_| 0)), numbers(15));
}

/// Limit must: exhaust source if n equals to input length and cost is 1 (`FlowLimitWeightedSpec.scala:46-53`).
#[test]
fn exhaust_source_if_n_equals_to_input_length_and_cost_is_1() {
  assert_eq!(limited(Source::from_vec(numbers(16)).limit_weighted(16, |_| 1)), numbers(16));
}

/// Limit must: exhaust a source if n >= accumulated cost (`FlowLimitWeightedSpec.scala:55-62`).
#[test]
fn exhaust_a_source_if_n_is_at_least_the_accumulated_cost() {
  assert_eq!(limited(weighted_words(16)), words());
}

/// Limit must: throw a StreamLimitReachedException when n < accumulated cost
/// (`FlowLimitWeightedSpec.scala:64-73`).
#[test]
fn throw_a_stream_limit_reached_exception_when_n_is_less_than_the_accumulated_cost() {
  assert_limit_reached(weighted_words(15), 15);
}
