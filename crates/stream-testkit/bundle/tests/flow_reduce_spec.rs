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

//! Port of `stream-tests/.../scaladsl/FlowReduceSpec.scala`.
//!
//! A function that throws is the `Err` of a `try_` constructor. `Source.runReduce(f)` with such a function is
//! `runWith(Sink.reduce(f))` (`Source.scala:201-202`).

extern crate fraktor_actor;

use std::{error::Error, fmt};

use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::{NoSuchElementError, StreamError},
  materializer::StreamMaterializer,
  operators::{basic_sources_sinks::SinkValue, AccumulateStage, MapStage},
  supervision::SupervisionDecider,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::StreamTestKit;

use super::{
  stage_blueprint::{await_some, head},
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

type IntFlow = Flow<i32, i32, NotUsed>;

/// `_ + _`.
fn add(sum: &mut i32, element: i32) {
  *sum += element;
}

/// `Flow[Int].filter(_ => true).map(identity)`. The operator belongs to `FlowWithContext`, so each element carries
/// an empty context through it.
fn pass() -> IntFlow {
  let flow = FlowWithContext::as_source_with_context(|_: &i32| ()).filter(|_| true);
  flow.as_flow().via(Flow::from_function(|(element, ())| element))
}

/// `Source(1 to 100).filter(_ => true).map(identity)`.
fn input_source() -> Source<i32, NotUsed> {
  Source::from_vec((1..=100).collect()).via(pass())
}

/// `inputSource.reduce[Int](_ + _).filter(_ => true).map(identity)`.
fn reduce_source() -> Source<i32, NotUsed> {
  input_source().via_stage(AccumulateStage::reduce(add)).via(pass())
}

/// `Flow[Int].filter(_ => true).map(identity).reduce(_ + _).filter(_ => true).map(identity)`.
fn reduce_flow() -> IntFlow {
  pass().via_stage(AccumulateStage::reduce(add)).via(pass())
}

/// `Sink.reduce[Int](_ + _)`.
fn reduce_sink() -> Sink<i32, SinkValue<i32>> {
  Sink::reduce(add)
}

/// `Sink.reduce[Int]((x, y) => if (fails(x, y)) throw TE("Boom!") else x + y)`.
fn failing_reduce(fails: fn(i32, i32) -> bool) -> Sink<i32, SinkValue<i32>> {
  Sink::try_reduce(move |sum: &mut i32, element: i32| {
    if fails(*sum, element) {
      return Err(TestError("Boom!"));
    }
    *sum += element;
    Ok(())
  })
}

/// `Await.result(start(materializer), 3.seconds)`, once every stage has stopped.
fn result_of<T: Clone>(
  start: impl FnOnce(&StreamMaterializer) -> Result<SinkValue<T>, StreamError>,
) -> Result<T, StreamError> {
  let mat = StreamSystem::start();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let future = start(&mat).expect("the stream runs");
    await_some("the materialized value", || future.value())
  })
}

/// `Await.result(source.runWith(sink), 3.seconds)`.
fn run(source: Source<i32, NotUsed>, sink: Sink<i32, SinkValue<i32>>) -> Result<i32, StreamError> {
  result_of(|mat| source.run_with(&sink, mat))
}

/// `the[Exception] thrownBy ... should be(TE("Boom!"))`.
fn assert_boom<T: fmt::Debug>(result: Result<T, StreamError>) {
  let error = result.expect_err("the stream must not succeed");
  assert_eq!(error.downcast_ref::<TestError>(), Some(&TestError("Boom!")), "unexpected error: {error}");
}

/// `intercept[NoSuchElementException] { ... }.getMessage should include("empty stream")`.
fn assert_empty(result: Result<i32, StreamError>) {
  let error = result.expect_err("an empty stream has no reduction");
  assert!(error.downcast_ref::<NoSuchElementError>().is_some(), "unexpected error: {error:?}");
  assert!(error.to_string().contains("empty stream"), "unexpected message: {error}");
}

/// The reduction of `1 to 100` when the function fails for the element 50 and `decider` supervises the sink.
fn supervised_reduction(decider: SupervisionDecider) -> i32 {
  let reduce = failing_reduce(|_, element| element == 50);
  run(input_source(), reduce.with_attributes(Attributes::supervision_strategy(decider))).expect("the stream goes on")
}

/// A Reduce must: work when using Source.runReduce (`FlowReduceSpec.scala:35-37`).
#[test]
fn work_when_using_source_run_reduce() {
  assert_eq!(result_of(|mat| input_source().run_reduce(add, mat)).expect("a sum"), EXPECTED);
}

/// A Reduce must: work when using Source.reduce (`FlowReduceSpec.scala:39-41`).
#[test]
fn work_when_using_source_reduce() {
  assert_eq!(run(reduce_source(), head()).expect("a sum"), EXPECTED);
}

/// A Reduce must: work when using Sink.reduce (`FlowReduceSpec.scala:43-45`).
#[test]
fn work_when_using_sink_reduce() {
  assert_eq!(run(input_source(), reduce_sink()).expect("a sum"), EXPECTED);
}

/// A Reduce must: work when using Flow.reduce (`FlowReduceSpec.scala:47-49`).
#[test]
fn work_when_using_flow_reduce() {
  assert_eq!(run(input_source().via(reduce_flow()), head()).expect("a sum"), EXPECTED);
}

/// A Reduce must: work when using Source.reduce + Flow.reduce + Sink.reduce (`FlowReduceSpec.scala:51-53`).
#[test]
fn work_when_using_source_reduce_flow_reduce_and_sink_reduce() {
  assert_eq!(run(reduce_source().via(reduce_flow()), reduce_sink()).expect("a sum"), EXPECTED);
}

/// A Reduce must: propagate an error (`FlowReduceSpec.scala:55-59`).
#[test]
fn propagate_an_error() {
  let failing = MapStage::try_new(|x: i32| if x > 50 { Err(TestError("Boom!")) } else { Ok(x) });
  // `Keep.none` gives `NotUsed`, whatever the elements are.
  let units = input_source().via_stage(failing).via(Flow::from_function(|_| ()));
  assert_boom(result_of(|mat| units.run_reduce(|(): &mut (), (): ()| (), mat)));
}

/// A Reduce must: complete future with failure when reducing function throws and the supervisor strategy decides to
/// stop (`FlowReduceSpec.scala:61-65`).
#[test]
fn complete_future_with_failure_when_the_reducing_function_throws_and_the_supervisor_strategy_decides_to_stop() {
  assert_boom(run(input_source(), failing_reduce(|sum, _| sum > 50)));
}

/// A Reduce must: resume with the accumulated state when the folding function throws and the supervisor strategy
/// decides to resume (`FlowReduceSpec.scala:67-73`).
#[test]
fn resume_with_the_accumulated_state_when_the_supervisor_strategy_decides_to_resume() {
  assert_eq!(supervised_reduction(SupervisionDecider::resuming()), EXPECTED - 50);
}

/// A Reduce must: resume and reset the state when the folding function throws when the supervisor strategy decides to
/// restart (`FlowReduceSpec.scala:75-81`).
#[test]
fn resume_and_reset_the_state_when_the_supervisor_strategy_decides_to_restart() {
  assert_eq!(supervised_reduction(SupervisionDecider::restarting()), (51..=100).sum::<i32>());
}

/// A Reduce must: fail on empty stream using Source.runReduce (`FlowReduceSpec.scala:83-87`).
#[test]
fn fail_on_empty_stream_using_source_run_reduce() {
  assert_empty(result_of(|mat| Source::empty().run_reduce(add, mat)));
}

/// A Reduce must: fail on empty stream using Flow.reduce (`FlowReduceSpec.scala:89-93`).
#[test]
fn fail_on_empty_stream_using_flow_reduce() {
  // `Sink.fold(0)(_ + _)`: there is no `Sink::fold` factory yet (`Sink.scala:437-438`).
  let fold = Flow::from_function(|element: i32| element)
    .via_stage(AccumulateStage::fold(0, add))
    .to_mat(head(), Keep::right)
    .named("foldSink");
  assert_empty(run(Source::empty().via(reduce_flow()), fold));
}

/// A Reduce must: fail on empty stream using Sink.reduce (`FlowReduceSpec.scala:95-99`).
#[test]
fn fail_on_empty_stream_using_sink_reduce() {
  assert_empty(run(Source::empty(), reduce_sink()));
}
