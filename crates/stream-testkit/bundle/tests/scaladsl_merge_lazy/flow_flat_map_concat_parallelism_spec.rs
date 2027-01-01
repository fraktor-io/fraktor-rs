// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0
//! `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapConcatParallelismSpec.scala`.
//!
//! `Flow` has no `flatMapConcat` with a parallelism yet, so [`concat_with`] wires `map(f).via(new FlattenConcat(parallelism))`
//! (`Flow.scala:2819-2820`) from the production stages. The kernel has no `Source.lazyFuture`, no
//! `Source.lazySingle` and no `Source.fromJavaStream` either. [`lazy`] and [`opened`] stand in for them.

extern crate fraktor_actor;

use std::{
  collections::hash_map::RandomState,
  error::Error,
  fmt,
  future::{ready, Future},
  hash::{BuildHasher, Hasher},
  iter,
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  thread::sleep,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::SchedulerTask;
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  operators::{
    basic_sources_sinks::TakeLastSink,
    flatten::FlattenStage,
    lazy_future_unfold::{FutureSource, LazySource},
    recover::RecoverSource,
    AccumulateStage, BufferStage, FlowStage, OnErrorCompleteStage, OverflowStrategy,
  },
  shape::{FlowShape, Inlet, Outlet},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPromise, TestSink, TestSubscriber};

use super::stream_system;
use crate::{
  from_materialization_spec::sink_of,
  fusing_spec::{flat_map, grouped, source_of},
  stage_blueprint::{await_some_within, head, StageBlueprint},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

/// The `patience` of the spec (`FlowFlatMapConcatParallelismSpec.scala:45-48`).
const PATIENCE: Duration = Duration::from_secs(60);
/// `checkValues` (`FlowFlatMapConcatParallelismSpec.scala:54`).
pub(super) const CHECK_VALUES: [usize; 8] = [1, 2, 4, 8, 16, 32, 64, 128];
const SOURCES: usize = 100_000;

/// `BoomException`.
#[derive(Debug)]
pub(super) struct BoomError;

impl fmt::Display for BoomError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("BOOM~~")
  }
}

impl Error for BoomError {}

/// The `IllegalStateException` of the case that checks the order.
#[derive(Debug)]
struct OrderError(i32, i32);

impl fmt::Display for OrderError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "expected {} + 1 == {}", self.0, self.1)
  }
}

impl Error for OrderError {}

/// `ThreadLocalRandom.current().nextInt(low, end)`.
pub(super) fn next_int(low: usize, end: usize) -> usize {
  low + (RandomState::new().build_hasher().finish() % (end - low) as u64) as usize
}

/// `Source(elements).flatMapConcat(parallelism, f)`.
fn concat_with<In: Clone + Send + Sync + 'static>(
  parallelism: usize,
  elements: Vec<In>,
  f: impl Fn(In) -> Source<i32> + Send + Sync + 'static,
) -> Source<i32> {
  let parallelism = NonZeroUsize::new(parallelism).expect("parallelism should >= 1");
  Source::from_vec(elements).via(flat_map(FlattenStage::concat(parallelism), f))
}

/// `Source(sources).flatMapConcat(parallelism, identity)`.
fn concat_all(parallelism: usize, sources: Vec<Source<i32>>) -> Source<i32> {
  concat_with(parallelism, sources, |source| source)
}

/// `Source.future(future)`. `None` is the `null` of the original.
pub(super) fn future<F>(create: impl Fn() -> F + Send + Sync + 'static) -> Source<i32>
where
  F: Future<Output = Result<Option<i32>, StreamError>> + Send + 'static,
{
  source_of(FutureSource::new_optional(create))
}

/// `Source.future(Future.successful(element))`.
pub(super) fn successful(element: Option<i32>) -> Source<i32> {
  future(move || ready(Ok(element)))
}

struct Complete(TestPromise<Option<i32>>, Option<i32>);

impl SchedulerTask for Complete {
  fn run(&self) {
    self.0.success(self.1);
  }
}

/// `Source.future(after(1.millis)(Future.successful(element)))`. The time runs from this call on.
pub(super) fn after_a_millisecond(mat: &mut StreamSystem, element: Option<i32>) -> Source<i32> {
  let promise = TestPromise::new();
  let task = Arc::new(Complete(promise.clone(), element));
  let executor = mat.actors().execution_context();
  let delay = dilated(Duration::from_millis(1));
  drop(mat.actors().scheduler().schedule_once(delay, task, executor).expect("the scheduler takes the task"));
  future(move || promise.future())
}

/// `Source.lazySingle(create)`, or `Source.lazyFuture` of a future that has completed with the element.
/// Both call `create` at the first pull and complete with the element (`LazySingleSource.scala:39-45`,
/// `LazyFutureSource.scala:45-60`), as `Source.lazySource` of a future source does.
pub(super) fn lazy(create: impl Fn() -> Option<i32> + Send + Sync + 'static) -> Source<i32> {
  source_of(LazySource::new(move || Ok(successful(create())))).map_materialized_value(|_| NotUsed)
}

/// `Source.fromJavaStream(() => Collections.singleton(element).stream())`: opens its elements at the start.
fn opened(element: i32) -> Source<i32> {
  source_of(RecoverSource::from_iterator(move || iter::once(element)))
}

/// `source.runWith(toSeq).futureValue`, where `toSeq` is `grouped(1000)` to `Sink.head`.
pub(super) fn to_seq(source: Source<i32>, mat: &StreamSystem) -> Vec<i32> {
  let first = source.via(grouped(1000)).run_with(&head(), mat).expect("the stream runs");
  await_some_within(PATIENCE, "the first group", || first.value()).expect("the stream succeeds")
}

/// `source.runWith(Sink.seq).map(_.sum).futureValue`.
pub(super) fn sum(source: &Source<i32>, mat: &StreamSystem) -> i64 {
  let elements = source.run_with(&sink_of(TakeLastSink::new(usize::MAX)), mat).expect("the stream runs");
  let elements: Vec<i32> =
    await_some_within(PATIENCE, "the end of the stream", || elements.value()).expect("the stream succeeds");
  elements.into_iter().map(i64::from).sum()
}

pub(super) fn run_with_probe(source: &Source<i32>, mat: &StreamSystem) -> Arc<TestSubscriber<i32>> {
  source.run_with(&TestSink::probe(), mat).expect("the stream runs")
}

/// `expectNoMessage(1.second)`.
fn quiet_second() {
  sleep(dilated(Duration::from_secs(1)));
}

/// The check after every case (`StreamSpec.scala:59-69`).
pub(super) fn assert_no_stage_left(mat: &StreamSystem) {
  StreamTestKit::assert_all_stages_stopped(mat, || ());
}

/// `FlowFlatMapConcatParallelismSpec.scala:58-73`.
#[test]
fn work_with_value_presented_sources_with_parallelism() {
  let mut mat = stream_system();
  for parallelism in CHECK_VALUES {
    let sources = vec![
      Source::empty(),
      Source::single(1),
      Source::empty(),
      Source::from_vec(vec![2, 3, 4]),
      successful(Some(5)),
      lazy(|| Some(6)),
      after_a_millisecond(&mut mat, Some(7)),
    ];
    assert_eq!(to_seq(concat_all(parallelism, sources), &mat), (1..=7).collect::<Vec<_>>(), "{parallelism}");
    assert_no_stage_left(&mat);
  }
}

/// The sources with an element that both generators of the original choose from, by a `kind` from 1 to 5.
fn presented(mat: &mut StreamSystem, kind: usize, element: i32) -> Source<i32> {
  match kind {
    | 1 => Source::single(element),
    | 2 => Source::from_vec(vec![element]),
    | 3 => opened(element),
    | 4 => successful(Some(element)),
    | _ => after_a_millisecond(mat, Some(element)),
  }
}

/// `generateRandomValuePresentedSources` (`FlowFlatMapConcatParallelismSpec.scala:75-89`).
pub(super) fn random_sources(mat: &mut StreamSystem, count: usize) -> (i64, Vec<Source<i32>>) {
  let mut sum = 0;
  let mut sources = Vec::with_capacity(count);
  for _ in 0..count {
    let kind = next_int(1, 10);
    if kind > 5 {
      sources.push(Source::empty());
    } else {
      sum += 1;
      sources.push(presented(mat, kind, 1));
    }
  }
  (sum, sources)
}

/// `generateSequencedValuePresentedSources` (`FlowFlatMapConcatParallelismSpec.scala:91-105`).
fn sequenced_sources(mat: &mut StreamSystem) -> (i64, Vec<Source<i32>>) {
  let elements = 0..SOURCES as i32;
  let sources = elements.clone().map(|element| presented(mat, next_int(1, 6), element)).collect();
  (elements.map(i64::from).sum(), sources)
}

/// `FlowFlatMapConcatParallelismSpec.scala:107-116`.
#[test]
fn work_with_generated_value_presented_sources_with_parallelism() {
  let mut mat = stream_system();
  for parallelism in CHECK_VALUES {
    let (expected, sources) = random_sources(&mut mat, SOURCES);
    assert_eq!(sum(&concat_all(parallelism, sources), &mat), expected, "{parallelism}");
    assert_no_stage_left(&mat);
  }
}

/// Fails unless each element is the one before it plus 1.
fn in_order() -> AccumulateStage<i32, i32> {
  AccumulateStage::try_stateful_map(
    || Ok(-1),
    |previous: &mut i32, current: i32| {
      if *previous + 1 != current {
        return Err(OrderError(*previous, current));
      }
      *previous = current;
      Ok(current)
    },
    |_| Ok(None),
  )
}

/// `FlowFlatMapConcatParallelismSpec.scala:118-134`.
#[test]
fn work_with_generated_value_sequenced_sources_with_parallelism() {
  let mut mat = stream_system();
  for parallelism in CHECK_VALUES {
    let (expected, sources) = sequenced_sources(&mut mat);
    assert_eq!(sum(&concat_all(parallelism, sources).via_stage(in_order()), &mat), expected, "{parallelism}");
    assert_no_stage_left(&mat);
  }
}

/// `onErrorComplete[BoomException]()`.
pub(super) fn on_boom_complete() -> Flow<i32, i32, NotUsed> {
  let stage = OnErrorCompleteStage::<i32>::matching(|error| error.downcast_ref::<BoomError>().is_some());
  Flow::from_graph(GraphFragment::from_stage(StageBlueprint::new(
    (1, 1),
    |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
    move |ins, outs, cx| stage.create_logic_and_materialized_value(ins[0], outs[0], cx),
  )))
}

/// `FlowFlatMapConcatParallelismSpec.scala:136-150`.
#[test]
fn work_with_value_presented_failed_sources() {
  let mat = stream_system();
  let sources = vec![
    Source::empty(),
    Source::single(1),
    Source::empty(),
    Source::from_vec(vec![2, 3, 4]),
    future(|| ready(Err(StreamError::from_error(BoomError)))),
    lazy(|| Some(5)),
  ];
  let source = concat_all(next_int(1, 129), sources).via(on_boom_complete());
  assert_eq!(to_seq(source, &mat), (1..=4).collect::<Vec<_>>());
  assert_no_stage_left(&mat);
}

/// `FlowFlatMapConcatParallelismSpec.scala:152-166`.
#[test]
fn treat_success_null_future_inner_sources_as_completion_without_element() {
  let mut mat = stream_system();
  let sources =
    vec![successful(None), Source::single(1), after_a_millisecond(&mut mat, None), lazy(|| None), Source::single(2)];
  assert_eq!(to_seq(concat_all(next_int(1, 129), sources), &mat), [1, 2]);
  assert_no_stage_left(&mat);
}

/// `FlowFlatMapConcatParallelismSpec.scala:168-183`.
#[test]
fn propagate_inner_source_failure_queued_behind_a_success_null_pending_future() {
  let mut mat = stream_system();
  let boom = StreamError::from_error(BoomError);
  let sources = vec![after_a_millisecond(&mut mat, None), Source::failed(boom.clone())];
  let probe = run_with_probe(&concat_all(4, sources), &mat);
  probe.request(1);
  let error = probe.expect_error();
  assert!(error.same_instance(&boom), "the downstream got another instance: {error:?}");
  assert_no_stage_left(&mat);
}

/// `FlowFlatMapConcatParallelismSpec.scala:185-197`.
#[test]
fn emit_completed_future_queued_behind_a_success_null_pending_future() {
  let mut mat = stream_system();
  let sources = vec![after_a_millisecond(&mut mat, None), successful(Some(42))];
  assert_eq!(to_seq(concat_all(4, sources), &mat), [42]);
  assert_no_stage_left(&mat);
}

/// `FlowFlatMapConcatParallelismSpec.scala:199-214`.
#[test]
fn work_with_value_presented_sources_when_demands_slow() {
  let mat = stream_system();
  let sources = vec![Source::empty(), Source::single(1), Source::from_vec(vec![2, 3, 4]), lazy(|| Some(5))];
  let probe = run_with_probe(&concat_all(next_int(1, 129), sources), &mat);
  let expect_no_message = || {
    quiet_second();
    probe.expect_no_message();
  };

  probe.request(1).expect_next(1);
  expect_no_message();
  probe.request(2).expect_next_n_elements([2, 3]);
  expect_no_message();
  probe.request(2).expect_next_n_elements([4, 5]).expect_complete();
  assert_no_stage_left(&mat);
}

/// `FlowFlatMapConcatParallelismSpec.scala:216-264`.
#[test]
fn can_do_pre_materialization_when_parallelism_is_greater_than_one() {
  let mat = stream_system();
  let parallelism = next_int(4, 65);
  let count = parallelism as i32;
  let materializations = Arc::new(AtomicUsize::new(0));
  let counter = materializations.clone();
  let source = concat_with(parallelism, (1..=count * 3).collect(), move |value| {
    let counter = counter.clone();
    let single = lazy(move || {
      counter.fetch_add(1, Ordering::SeqCst);
      Some(value)
    });
    single.via_stage(BufferStage::new(1, OverflowStrategy::Backpressure))
  });
  let probe = run_with_probe(&source, &mat);
  let expect_materialized = |expected: usize| {
    quiet_second();
    assert_eq!(materializations.swap(0, Ordering::SeqCst), expected, "parallelism is {parallelism}");
  };
  expect_materialized(0);

  probe.request(1);
  probe.expect_next_with_timeout_pf(Duration::from_secs(1), |element| (*element == 1).then_some(()));
  expect_materialized(parallelism + 1);

  probe.request(2).expect_next_n_elements([2, 3]);
  expect_materialized(2);

  probe.request(i64::from(count - 3)).expect_next_n_elements(4..=count);
  expect_materialized(parallelism - 3);

  probe.request(i64::from(count)).expect_next_n_elements(count + 1..=count * 2);
  expect_materialized(parallelism);

  probe.request(i64::from(count)).expect_next_n_elements(count * 2 + 1..=count * 3);
  expect_materialized(0);
  probe.expect_complete();
  assert_no_stage_left(&mat);
}
