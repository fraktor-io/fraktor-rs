// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/EagerFutureSinkSpec.scala` (Pekko v2.0.0).
//!
//! There is no `Sink::eager_future_sink` yet, so [`eager_future_sink`] wraps the stage as `Sink.scala:765-766` does.
//! [`run`] gives each stream a system of its own and checks that no stage is left over, as `StreamSpec.scala:46-73`
//! does.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  future::{ready, Future},
};

use fraktor_stream_kernel::kernel::{
  async_map::StageFuture,
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  operators::{
    basic_sources_sinks::{SinkValue, TakeLastSink},
    lazy_future_unfold::EagerFutureSink,
    AccumulateStage,
  },
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPromise};

use super::{
  from_materialization_spec::{await_some, await_value, head, sink_of},
  stage_blueprint::concat,
  stream_system::StreamSystem,
};

type SeqSink = Sink<i32, SinkValue<Vec<i32>>>;

/// `TE("")`.
#[derive(Debug)]
struct TestError;

impl fmt::Display for TestError {
  fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
    Ok(())
  }
}

impl Error for TestError {}

fn te() -> StreamError {
  StreamError::from_error(TestError)
}

/// `StreamSpec("initial-input-buffer-size = 1, max-input-buffer-size = 1")` (`EagerFutureSinkSpec.scala:27-30`).
fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(1, 1).expect("a valid input buffer"))
}

/// `Sink.seq`.
fn seq() -> SeqSink {
  sink_of(TakeLastSink::new(usize::MAX))
}

/// `Sink.fold(0)(_ + _)`.
fn sum() -> Sink<i32, SinkValue<i32>> {
  Flow::from_function(|element: i32| element)
    .via_stage(AccumulateStage::fold(0, |sum: &mut i32, element: i32| *sum += element))
    .to_mat(head(), Keep::right)
}

fn range(to: i32) -> Source<i32> {
  Source::from_vec((1..=to).collect())
}

/// `Source.empty`.
fn empty() -> Source<i32> {
  range(0)
}

/// `Sink.eagerFutureSink(future)`.
fn eager_future_sink<M: Send + 'static, F>(future: impl Fn() -> F + Send + Sync + 'static) -> Sink<i32, SinkValue<M>>
where
  F: Future<Output = Result<Sink<i32, M>, StreamError>> + Send + 'static,
{
  sink_of(EagerFutureSink::new(move || Box::pin(future()) as StageFuture<Sink<i32, M>>))
}

/// `Sink.eagerFutureSink(Future.successful(sink))`.
fn completed<M: Send + 'static>(sink: Sink<i32, M>) -> Sink<i32, SinkValue<M>> {
  eager_future_sink(move || ready(Ok(sink.clone())))
}

/// `Sink.eagerFutureSink(promise.future)`.
fn pending(promise: &TestPromise<SeqSink>) -> Sink<i32, SinkValue<SinkValue<Vec<i32>>>> {
  let promise = promise.clone();
  eager_future_sink(move || promise.future())
}

/// `result.flatten.futureValue`, or `result.flatten.failed.futureValue` for the error.
fn flattened<T: Clone>(result: &SinkValue<SinkValue<T>>) -> Result<T, StreamError> {
  await_value(result).and_then(|inner| await_value(&inner))
}

/// Runs `source` into `sink`, does `then` once the stream runs, and gives `result.flatten`. All stages stop.
fn run<T: Clone + Send + 'static>(
  source: &Source<i32>,
  sink: &Sink<i32, SinkValue<SinkValue<T>>>,
  then: impl FnOnce(),
) -> Result<T, StreamError> {
  let mat = stream_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let result = source.run_with(sink, &mat).expect("the stream runs");
    then();
    flattened(&result)
  })
}

/// `source.toMat(Sink.eagerFutureSink(Future.successful(sink)))(Keep.right).run().flatten.futureValue`.
fn run_completed<T: Clone + Send + 'static>(
  source: &Source<i32>,
  sink: Sink<i32, SinkValue<T>>,
) -> Result<T, StreamError> {
  run(source, &completed(sink), || ())
}

/// Runs `source` into the sink of a promise, which `Sink.seq` completes once the stream runs.
fn run_completed_later(source: &Source<i32>) -> Result<Vec<i32>, StreamError> {
  let promise = TestPromise::new();
  run(source, &pending(&promise), || {
    promise.success(seq());
  })
}

fn assert_failed_with<T: fmt::Debug>(result: Result<T, StreamError>, ex: &StreamError) {
  let error = result.expect_err("a failed future");
  assert!(error.same_instance(ex), "unexpected error: {error:?}");
}

/// Sink.eagerFutureSink must: work with an already-completed future (`EagerFutureSinkSpec.scala:36-43`).
#[test]
fn work_with_an_already_completed_future() {
  assert_eq!(run_completed(&range(3), seq()).expect("a value"), [1, 2, 3]);
}

/// Sink.eagerFutureSink must: work when the future completes after elements arrive
/// (`EagerFutureSinkSpec.scala:45-54`).
#[test]
fn work_when_the_future_completes_after_elements_arrive() {
  assert_eq!(run_completed_later(&range(3)).expect("a value"), [1, 2, 3]);
}

/// Sink.eagerFutureSink must: handle an empty stream with an already-completed future
/// (`EagerFutureSinkSpec.scala:56-64`).
#[test]
fn handle_an_empty_stream_with_an_already_completed_future() {
  assert_eq!(run_completed(&empty(), seq()).expect("a value"), Vec::<i32>::new());
}

/// Sink.eagerFutureSink must: handle an empty stream with a pending future (`EagerFutureSinkSpec.scala:66-76`).
#[test]
fn handle_an_empty_stream_with_a_pending_future() {
  assert_eq!(run_completed_later(&empty()).expect("a value"), Vec::<i32>::new());
}

/// Sink.eagerFutureSink must: propagate failure when the future fails (`EagerFutureSinkSpec.scala:78-85`).
#[test]
fn propagate_failure_when_the_future_fails() {
  let ex = te();
  let failed = ex.clone();
  let sink = eager_future_sink(move || ready(Err::<SeqSink, _>(failed.clone())));
  assert_failed_with(run(&range(3), &sink, || ()), &ex);
}

/// Sink.eagerFutureSink must: propagate upstream failure (`EagerFutureSinkSpec.scala:87-95`).
#[test]
fn propagate_upstream_failure() {
  let ex = te();
  assert_failed_with(run_completed(&Source::failed(ex.clone()), seq()), &ex);
}

/// Sink.eagerFutureSink must: propagate upstream failure when the future is still pending
/// (`EagerFutureSinkSpec.scala:97-107`).
#[test]
fn propagate_upstream_failure_when_the_future_is_still_pending() {
  let ex = te();
  assert_failed_with(run_completed_later(&Source::failed(ex.clone())), &ex);
}

/// Sink.eagerFutureSink must: propagate upstream failure when element was buffered and future resolves later
/// (`EagerFutureSinkSpec.scala:109-119`).
#[test]
fn propagate_upstream_failure_when_element_was_buffered_and_future_resolves_later() {
  let ex = te();
  assert_failed_with(run_completed_later(&range(1).via(concat(Source::failed(ex.clone())))), &ex);
}

/// Sink.eagerFutureSink must: work with Sink.fold on a non-empty stream (`EagerFutureSinkSpec.scala:121-128`).
#[test]
fn work_with_sink_fold_on_a_non_empty_stream() {
  assert_eq!(run_completed(&range(3), sum()).expect("a value"), 6);
}

/// Sink.eagerFutureSink must: work with Sink.fold on an empty stream (`EagerFutureSinkSpec.scala:130-138`).
#[test]
fn work_with_sink_fold_on_an_empty_stream() {
  assert_eq!(run_completed(&empty(), sum()).expect("a value"), 0);
}

/// Sink.eagerFutureSink must: not throw NeverMaterializedException on empty stream (unlike futureSink)
/// (`EagerFutureSinkSpec.scala:140-148`).
#[test]
fn not_throw_never_materialized_exception_on_empty_stream() {
  assert_eq!(run_completed(&empty(), seq()).expect("a value"), Vec::<i32>::new());
}

/// Sink.eagerFutureSink must: materialize inner sink immediately when the future is already completed (even with no
/// elements yet) (`EagerFutureSinkSpec.scala:150-160`).
#[test]
fn materialize_inner_sink_immediately_when_the_future_is_already_completed() {
  let mat = stream_system();
  let foreach = Flow::from_function(|_: i32| NotUsed).to_mat(Sink::ignore(), Keep::right);
  let inner_mat_promise = TestPromise::new();
  let materialized = inner_mat_promise.clone();
  let sink = foreach.map_materialized_value(move |_| materialized.success(()));
  let (_maybe, _result) = Source::maybe().to_mat(completed(sink), Keep::both).run(&mat).expect("the stream runs");
  await_some(|| inner_mat_promise.is_completed().then_some(()));
  // Nothing ends this stream, so it is stopped before the check, as `stopAllChildren` does.
  StreamTestKit::assert_all_stages_stopped(&mat, || mat.shutdown());
}

/// Sink.eagerFutureSink must: cancel upstream when inner sink cancels (`EagerFutureSinkSpec.scala:162-169`).
#[test]
fn cancel_upstream_when_inner_sink_cancels() {
  assert_eq!(run_completed(&range(5), head()).expect("a value"), 1);
}

/// Sink.eagerFutureSink must: propagate failure when the future fails late (`EagerFutureSinkSpec.scala:171-179`).
#[test]
fn propagate_failure_when_the_future_fails_late() {
  let (mat, ex, promise) = (stream_system(), te(), TestPromise::new());
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let result = range(3).run_with(&pending(&promise), &mat).expect("the stream runs");
    promise.failure(ex.clone());
    assert_failed_with(await_value(&result).map(drop), &ex);
  });
}

/// Sink.eagerFutureSink must: fail the materialized value on abrupt termination before future completion
/// (`EagerFutureSinkSpec.scala:181-191`).
#[test]
fn fail_the_materialized_value_on_abrupt_termination_before_future_completion() {
  let (mat, promise) = (stream_system(), TestPromise::new());
  let sink = pending(&promise);
  let (_maybe, result) = Source::maybe().to_mat(sink, Keep::both).run(&mat).expect("the stream runs");
  StreamTestKit::assert_all_stages_stopped(&mat, || mat.shutdown());
  let error = await_value(&result).map(drop).expect_err("a failed future");
  assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "unexpected error: {error}");
}
