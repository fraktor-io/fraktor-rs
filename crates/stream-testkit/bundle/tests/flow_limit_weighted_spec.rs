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
//!
//! There is no `Flow.limitWeighted` (`Flow.scala:1953`) and no stage of its own (`Ops.scala:855-886`) yet. The cases
//! run `FlowWithContext::limit_weighted`, through which each element carries an empty context. In Pekko that operator
//! is built on `Flow.limitWeighted` (`FlowWithContextOps.scala:380-381`).
//!
//! The case at `:64-73` is open. It expects a `StreamLimitReachedException`, and `limitWeighted` fails with an error
//! that has only a message.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  graph_ops::GraphFragment,
  operators::{
    basic_sources_sinks::{HeadOptionSink, SinkValue},
    SinkStage,
  },
  shape::Inlet,
  traversal::NotUsed,
};

use super::{
  flow_grouped_weighted_spec::grouped_weighted,
  stage_blueprint::{await_result, head, StageBlueprint},
  stream_system::StreamSystem,
};

fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// `limitWeighted(n)(costFn)`.
fn limit_weighted<T: Send + 'static>(n: u64, cost: impl Fn(&T) -> u64 + Send + Sync + 'static) -> Flow<T, T, NotUsed> {
  let flow = FlowWithContext::as_source_with_context(|_: &T| ()).limit_weighted(n, cost);
  flow.as_flow().via(Flow::from_function(|(element, ())| element))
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

/// `Source(input).via(limit).grouped(Integer.MAX_VALUE)`, where `grouped(n)` is `GroupedWeighted(n, oneLong)`
/// (`Flow.scala:1839-1840`).
fn grouped<T: Clone + Send + Sync + 'static>(input: Vec<T>, limit: Flow<T, T, NotUsed>) -> Source<Vec<T>, NotUsed> {
  Source::from_vec(input).via(limit).via(grouped_weighted(u64::from(i32::MAX.unsigned_abs()), |_| 1))
}

/// `Await.result(grouped.runWith(Sink.head), remainingOrDefault)`.
pub(crate) fn limited<T: Clone + Send + Sync + 'static>(input: Vec<T>, limit: Flow<T, T, NotUsed>) -> Vec<T> {
  await_result(&grouped(input, limit).run_with(&head(), &stream_system()).expect("the stream runs"))
}

/// `Await.result(grouped.runWith(Sink.headOption), remainingOrDefault)` for an empty source.
pub(crate) fn limited_empty(limit: Flow<i32, i32, NotUsed>) -> Option<Vec<i32>> {
  await_result(&grouped(Vec::new(), limit).run_with(&head_option(), &stream_system()).expect("the stream runs"))
}

/// Limit must: produce empty sequence regardless of cost when source is empty and n = 0
/// (`FlowLimitWeightedSpec.scala:28-35`).
#[test]
fn produce_empty_sequence_regardless_of_cost_when_source_is_empty_and_n_is_0() {
  assert_eq!(limited_empty(limit_weighted(0, |_| 999_999)), None);
}

/// Limit must: always exhaust a source regardless of n (as long as n > 0) if cost is 0
/// (`FlowLimitWeightedSpec.scala:37-44`).
#[test]
fn always_exhaust_a_source_regardless_of_n_if_cost_is_0() {
  let input: Vec<i32> = (1..=15).collect();
  assert_eq!(limited(input.clone(), limit_weighted(1, |_| 0)), input);
}

/// Limit must: exhaust source if n equals to input length and cost is 1 (`FlowLimitWeightedSpec.scala:46-53`).
#[test]
fn exhaust_source_if_n_equals_to_input_length_and_cost_is_1() {
  let input: Vec<i32> = (1..=16).collect();
  assert_eq!(limited(input.clone(), limit_weighted(input.len() as u64, |_| 1)), input);
}

/// Limit must: exhaust a source if n >= accumulated cost (`FlowLimitWeightedSpec.scala:55-62`).
#[test]
fn exhaust_a_source_if_n_is_at_least_the_accumulated_cost() {
  let input = vec!["this", "is", "some", "string"];
  let n = input.concat().len() as u64;
  assert_eq!(limited(input.clone(), limit_weighted(n, |e: &&str| e.len() as u64)), input);
}
