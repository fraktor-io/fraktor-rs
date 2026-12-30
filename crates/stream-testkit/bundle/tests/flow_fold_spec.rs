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

//! Port of `stream-tests/.../scaladsl/FlowFoldSpec.scala`.
//!
//! There is no `Sink::fold` factory yet. [`fold_sink`] puts the sink together from the same two stages as Pekko:
//! `Flow[T].fold(zero)(f).toMat(Sink.head)(Keep.right)` (`Sink.scala:437-438`). `Source.runFold` runs that sink
//! (`Source.scala:168-169`). A function that throws is the `Err` of a `try_` constructor.

extern crate fraktor_actor;

use std::{error::Error, fmt, iter};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  operators::{basic_sources_sinks::SinkValue, recover::RecoverSource, AccumulateStage, MapStage, SourceStage},
  shape::Outlet,
  supervision::SupervisionDecider,
  traversal::{Keep, NotUsed},
};

use super::{
  stage_blueprint::{await_result, await_some, head, StageBlueprint},
  stream_system::StreamSystem,
};

/// `input.sum` of `1 to 100`.
const EXPECTED: i32 = 5050;

/// `Utils.TE`, a case class: two of them are equal when their messages are.
#[derive(Debug, PartialEq)]
struct TestError(&'static str);

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for TestError {}

/// `Source(1 to 100)`.
fn input_source() -> Source<i32, NotUsed> {
  Source::from_vec((1..=100).collect())
}

/// `fold(0)(_ + _)`.
fn sum() -> AccumulateStage<i32, i32> {
  AccumulateStage::fold(0, |sum: &mut i32, element: i32| *sum += element)
}

/// `inputSource.fold[Int](0)(_ + _)`.
fn fold_source() -> Source<i32, NotUsed> {
  input_source().via_stage(sum())
}

/// `Flow[Int].fold(0)(_ + _)`.
fn fold_flow() -> Flow<i32, i32, NotUsed> {
  Flow::from_function(|element: i32| element).via_stage(sum())
}

/// The `Sink.fold` whose zero and function are those of `stage`.
fn fold_sink<U: Clone + Send + Sync + 'static>(stage: AccumulateStage<i32, U>) -> Sink<i32, SinkValue<U>> {
  Flow::from_function(|element: i32| element).via_stage(stage).to_mat(head(), Keep::right).named("foldSink")
}

/// `Sink.fold(0)((x, y) => if (fails(x, y)) throw TE("Boom!") else x + y)`.
fn failing_sum(fails: fn(i32, i32) -> bool) -> Sink<i32, SinkValue<i32>> {
  fold_sink(AccumulateStage::try_fold(0, move |sum: &mut i32, element: i32| {
    if fails(*sum, element) {
      return Err(TestError("Boom!"));
    }
    *sum += element;
    Ok(())
  }))
}

/// `Await.result(source.runWith(sink), 3.seconds)`.
fn run(source: Source<i32, NotUsed>, sink: &Sink<i32, SinkValue<i32>>) -> i32 {
  await_result(&source.run_with(sink, &StreamSystem::start()).expect("the stream runs"))
}

/// `the[Exception] thrownBy Await.result(source.runWith(sink), 3.seconds) should be(TE("Boom!"))`.
fn assert_boom<U: Clone + fmt::Debug + Send + 'static>(source: Source<i32, NotUsed>, sink: &Sink<i32, SinkValue<U>>) {
  let mat = StreamSystem::start();
  let value = source.run_with(sink, &mat).expect("the stream runs");
  let error: StreamError =
    await_some("the failure of the stream", || value.value()).expect_err("the stream must not succeed");
  assert_eq!(error.downcast_ref::<TestError>(), Some(&TestError("Boom!")), "unexpected error: {error}");
}

/// The sum of `1 to 100` when the function fails for the element 50 and `decider` supervises the sink.
fn supervised_sum(decider: SupervisionDecider) -> i32 {
  let sink = failing_sum(|_, element| element == 50).with_attributes(Attributes::supervision_strategy(decider));
  run(input_source(), &sink)
}

/// A Fold must: work when using Source.runFold (`FlowFoldSpec.scala:36-38`).
#[test]
fn work_when_using_source_run_fold() {
  assert_eq!(run(input_source(), &fold_sink(sum())), EXPECTED);
}

/// A Fold must: work when using Source.fold (`FlowFoldSpec.scala:40-42`).
#[test]
fn work_when_using_source_fold() {
  assert_eq!(run(fold_source(), &head()), EXPECTED);
}

/// A Fold must: work when using Sink.fold (`FlowFoldSpec.scala:44-46`).
#[test]
fn work_when_using_sink_fold() {
  assert_eq!(run(input_source(), &fold_sink(sum())), EXPECTED);
}

/// A Fold must: work when using Flow.fold (`FlowFoldSpec.scala:48-50`).
#[test]
fn work_when_using_flow_fold() {
  assert_eq!(run(input_source().via(fold_flow()), &head()), EXPECTED);
}

/// A Fold must: work when using Source.fold + Flow.fold + Sink.fold (`FlowFoldSpec.scala:52-54`).
#[test]
fn work_when_using_source_fold_flow_fold_and_sink_fold() {
  assert_eq!(run(fold_source().via(fold_flow()), &fold_sink(sum())), EXPECTED);
}

/// A Fold must: propagate an error (`FlowFoldSpec.scala:56-60`).
#[test]
fn propagate_an_error() {
  let source =
    input_source().via_stage(MapStage::try_new(|x: i32| if x > 50 { Err(TestError("Boom!")) } else { Ok(x) }));
  assert_boom(source, &fold_sink(AccumulateStage::fold((), |(): &mut (), _: i32| ())));
}

/// A Fold must: complete future with failure when the folding function throws and the supervisor strategy decides
/// to stop (`FlowFoldSpec.scala:62-66`).
#[test]
fn complete_future_with_failure_when_the_folding_function_throws_and_the_supervisor_strategy_decides_to_stop() {
  assert_boom(input_source(), &failing_sum(|sum, _| sum > 50));
}

/// A Fold must: resume with the accumulated state when the folding function throws and the supervisor strategy
/// decides to resume (`FlowFoldSpec.scala:68-75`).
#[test]
fn resume_with_the_accumulated_state_when_the_supervisor_strategy_decides_to_resume() {
  assert_eq!(supervised_sum(SupervisionDecider::resuming()), EXPECTED - 50);
}

/// A Fold must: resume and reset the state when the folding function throws when the supervisor strategy decides to
/// restart (`FlowFoldSpec.scala:77-84`).
#[test]
fn resume_and_reset_the_state_when_the_supervisor_strategy_decides_to_restart() {
  assert_eq!(supervised_sum(SupervisionDecider::restarting()), (51..=100).sum::<i32>());
}

/// A Fold must: complete future and return zero given an empty stream (`FlowFoldSpec.scala:86-91`).
#[test]
fn complete_future_and_return_zero_given_an_empty_stream() {
  // `Source.fromIterator(() => Iterator.empty)`.
  let stage = StageBlueprint::new(
    (0, 1),
    |stage| Outlet::new(stage, 0),
    |_, outs, cx| RecoverSource::from_iterator(iter::empty::<i32>).create_logic_and_materialized_value(outs[0], cx),
  );
  assert_eq!(run(Source::from_graph(GraphFragment::from_stage(stage)), &fold_sink(sum())), 0);
}
