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

//! Port of `stream-tests/.../scaladsl/FlowRecoverWithSpec.scala` (#1889).
//!
//! `Source.fromJavaStream(() => Stream.of(..))` is [`RecoverSource::from_iterator`]: `RecoverWith` opens a
//! fresh stream and emits its elements without counting an attempt, as it does for an iterator
//! (`Ops.scala:2398-2405`).
//! `Source(list).map(f)` alternatives are composed source graphs ([`RecoverSource::from_graph`]);
//! `Source(list)`, `Source.single`, `Source.empty`, `Source.failed` and a completed `Source.future`
//! keep their value-presented fast paths (`Ops.scala:2375-2414`).

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  future::ready,
  sync::{
    atomic::{AtomicI32, Ordering},
    Arc, Mutex,
  },
  thread::sleep,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::Source,
  error::StreamError,
  operators::{
    recover::{RecoverSource, RecoverWithStage},
    sink::OnCompleteSink,
    FlowStage, MapStage,
  },
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, TestPromise, TestSink};

use crate::{stream_system::StreamSystem, stream_test_kit_spec::dilated};

macro_rules! test_error {
  ($name:ident) => {
    #[derive(Debug)]
    struct $name(&'static str);

    impl fmt::Display for $name {
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
      }
    }

    impl Error for $name {}
  };
}

test_error!(TestError);
test_error!(IndexOutOfBoundsException);
test_error!(IllegalArgumentException);
test_error!(IllegalStateException);

fn ex() -> StreamError {
  StreamError::from_error(TestError("ex"))
}

fn is<E: Error + 'static>(e: &StreamError) -> bool {
  e.downcast_ref::<E>().is_some()
}

/// `Source(1 to n).map(a => if (a == at) throw error() else a)`.
fn mapped_source(
  n: i32,
  at: i32,
  error: fn() -> StreamError,
) -> (Vec<Result<i32, StreamError>>, Arc<dyn FlowStage<Mat = NotUsed>>) {
  let elements = (1..=n).map(Ok).collect();
  let map = MapStage::try_new(move |a: i32| if a == at { Err(error()) } else { Ok(a) });
  (elements, Arc::new(map))
}

/// `Source(elements).map(m => if (m == at) throw error() else m)` as an alternative source graph.
fn mapped_graph(elements: Vec<i32>, at: i32, error: fn() -> StreamError) -> RecoverSource<i32> {
  RecoverSource::from_graph(move || {
    elements.clone().into_iter().map(move |m| if m == at { Err(error()) } else { Ok(m) })
  })
}

fn run_mapped(
  n: i32,
  at: i32,
  error: fn() -> StreamError,
  recover: RecoverWithStage<i32>,
) -> LinearStreamProbe<i32, i32> {
  let (elements, map) = mapped_source(n, at, error);
  LinearStreamProbe::scripted(elements, vec![map, Arc::new(recover)], &Attributes::none())
}

fn run_failed(recover: RecoverWithStage<i32>) -> LinearStreamProbe<i32, i32> {
  LinearStreamProbe::scripted(vec![Err(ex())], vec![Arc::new(recover)], &Attributes::none())
}

/// `Source.future(Future.failed(ex))`.
fn failed_future() -> RecoverSource<i32> {
  RecoverSource::future(|| ready(Err(ex())))
}

/// `Source.future(Future.successful(element))`.
fn completed_future(element: i32) -> RecoverSource<i32> {
  RecoverSource::future(move || ready(Ok(element)))
}

fn counter() -> Arc<AtomicI32> {
  Arc::new(AtomicI32::new(0))
}

fn increment(counter: &AtomicI32) -> i32 {
  counter.fetch_add(1, Ordering::SeqCst) + 1
}

#[test]
fn recover_when_there_is_a_handler() {
  run_mapped(4, 3, ex, RecoverWithStage::new(|_| Some(RecoverSource::from_vec(vec![0, -1]))))
    .request(2)
    .expect_next_n([1, 2])
    .request(1)
    .expect_next(0)
    .request(1)
    .expect_next(-1)
    .expect_complete();
}

#[test]
fn recover_with_empty_source() {
  run_mapped(4, 3, ex, RecoverWithStage::new(|_| Some(RecoverSource::empty())))
    .request(2)
    .expect_next_n([1, 2])
    .request(1)
    .expect_complete();
}

#[test]
fn recover_with_a_completed_future_source() {
  run_failed(RecoverWithStage::new(|_| Some(completed_future(3)))).request(1).expect_next(3).expect_complete();
}

/// The same source as the first one of a stream (`GraphStages.scala:406-433`).
#[test]
fn a_future_source_runs_as_a_primary_source() {
  let (mut probe, _) = LinearStreamProbe::<i32, i32>::from_source_stage(
    &completed_future(3),
    vec![Arc::new(MapStage::new(|a: i32| a))],
    &Attributes::none(),
  );
  probe.request(1).expect_next(3).expect_complete();
}

#[test]
fn recover_with_a_failed_future_source() {
  let count = counter();
  let c = count.clone();
  run_failed(RecoverWithStage::new(move |_| {
    Some(if increment(&c) < 100 { failed_future() } else { RecoverSource::single(101) })
  }))
  .request(100)
  .expect_next(101)
  .expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 100);
}

#[test]
fn recover_with_a_failed_source() {
  let count = counter();
  let c = count.clone();
  run_failed(RecoverWithStage::new(move |_| {
    Some(if increment(&c) < 100 { RecoverSource::failed(ex()) } else { RecoverSource::single(101) })
  }))
  .request(100)
  .expect_next(101)
  .expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 100);
}

/// `FlowRecoverWithSpec.scala:118-125`.
#[test]
fn recover_with_a_java_stream_source() {
  run_failed(RecoverWithStage::new(|_| Some(RecoverSource::from_iterator(|| [1, 2, 3].into_iter()))))
    .request(4)
    .expect_next_n([1, 2, 3])
    .expect_complete();
}

#[test]
fn recover_with_single_source() {
  run_mapped(4, 3, ex, RecoverWithStage::new(|_| Some(RecoverSource::single(3))))
    .request(2)
    .expect_next_n([1, 2])
    .request(1)
    .expect_next(3)
    .expect_complete();
}

#[test]
fn cancel_substream_if_parent_is_terminated_when_there_is_a_handler() {
  run_mapped(4, 3, ex, RecoverWithStage::new(|_| Some(RecoverSource::from_vec(vec![0, -1]))))
    .request(2)
    .expect_next_n([1, 2])
    .request(1)
    .expect_next(0)
    .cancel(None)
    .expect_no_message();
}

#[test]
fn failed_stream_if_handler_is_not_for_such_exception_type() {
  let mut probe = run_mapped(
    3,
    2,
    ex,
    RecoverWithStage::new(|e: &StreamError| is::<IndexOutOfBoundsException>(e).then(|| RecoverSource::single(0))),
  );
  probe.request(1).expect_next(1).request(1);
  assert!(is::<TestError>(&probe.expect_error()));
}

#[test]
fn be_able_to_recover_with_the_same_unmaterialized_source_if_configured() {
  run_mapped(3, 3, ex, RecoverWithStage::new(|_| Some(mapped_graph(vec![1, 2, 3], 3, ex))))
    .request(2)
    .expect_next_n([1, 2])
    .request(2)
    .expect_next_n([1, 2])
    .request(2)
    .expect_next_n([1, 2])
    .cancel(None);
}

#[test]
fn not_influence_stream_when_there_is_no_exceptions() {
  LinearStreamProbe::<i32, i32>::from_elements(
    (1..=3).collect(),
    vec![Arc::new(MapStage::new(|a: i32| a)), Arc::new(RecoverWithStage::new(|_| Some(RecoverSource::single(0))))],
  )
  .request(3)
  .expect_next_n(1..=3)
  .expect_complete();
}

#[test]
fn finish_stream_if_it_is_empty() {
  LinearStreamProbe::<i32, i32>::from_elements(
    Vec::new(),
    vec![Arc::new(MapStage::new(|a: i32| a)), Arc::new(RecoverWithStage::new(|_| Some(RecoverSource::single(0))))],
  )
  .request(3)
  .expect_complete();
}

fn index_out_of_bounds() -> StreamError {
  StreamError::from_error(IndexOutOfBoundsException("index"))
}

fn illegal_argument() -> StreamError {
  StreamError::from_error(IllegalArgumentException("illegal"))
}

#[test]
fn switch_the_second_time_if_alternative_source_throws_exception() {
  let recover = RecoverWithStage::new(|e: &StreamError| {
    if is::<IndexOutOfBoundsException>(e) {
      Some(mapped_graph(vec![11, 22], 22, illegal_argument))
    } else if is::<IllegalArgumentException>(e) {
      Some(RecoverSource::from_vec(vec![33, 44]))
    } else {
      None
    }
  });
  run_mapped(3, 3, index_out_of_bounds, recover)
    .request(2)
    .expect_next_n([1, 2])
    .request(2)
    .expect_next_n([11, 33])
    .request(1)
    .expect_next(44)
    .expect_complete();
}

#[test]
fn terminate_with_exception_if_partial_function_fails_to_match_after_an_alternative_source_failure() {
  let recover = RecoverWithStage::new(|e: &StreamError| {
    is::<IndexOutOfBoundsException>(e).then(|| mapped_graph(vec![11, 22], 22, ex))
  });
  let mut probe = run_mapped(3, 3, index_out_of_bounds, recover);
  probe.request(2).expect_next_n([1, 2]).request(1).expect_next_n([11]).request(1);
  assert!(is::<TestError>(&probe.expect_error()));
}

#[test]
fn terminate_with_exception_after_set_number_of_retries() {
  let recover = RecoverWithStage::with_retries(3, |_| Some(mapped_graph(vec![11, 22, 33], 33, ex)));
  let mut probe = run_mapped(3, 3, index_out_of_bounds, recover);
  probe.request(100).expect_next_n([1, 2]).expect_next_n([11, 22]).expect_next_n([11, 22]).expect_next_n([11, 22]);
  assert!(is::<TestError>(&probe.expect_error()));
}

#[test]
fn terminate_with_exception_after_set_number_of_retries_with_failed_source() {
  let mut probe = run_failed(RecoverWithStage::with_retries(3, |_| Some(RecoverSource::failed(ex()))));
  probe.request(1);
  assert!(is::<TestError>(&probe.expect_error()));
}

#[test]
fn terminate_with_exception_after_set_number_of_retries_with_failed_future_source() {
  let mut probe = run_failed(RecoverWithStage::with_retries(3, |_| Some(failed_future())));
  probe.request(1);
  assert!(is::<TestError>(&probe.expect_error()));
}

#[test]
fn count_retries_correctly_with_failed_source() {
  let count = counter();
  let c = count.clone();
  run_failed(RecoverWithStage::with_retries(5, move |_| {
    Some(if increment(&c) < 5 { RecoverSource::failed(ex()) } else { RecoverSource::single(42) })
  }))
  .request(1)
  .expect_next(42)
  .expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 5);
}

#[test]
fn count_retries_correctly_with_failed_future_source() {
  let count = counter();
  let c = count.clone();
  run_failed(RecoverWithStage::with_retries(5, move |_| {
    Some(if increment(&c) < 5 { failed_future() } else { RecoverSource::single(42) })
  }))
  .request(1)
  .expect_next(42)
  .expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 5);
}

#[test]
fn exhaust_retries_with_failed_source_and_then_fail() {
  let count = counter();
  let c = count.clone();
  let mut probe = run_failed(RecoverWithStage::with_retries(3, move |_| {
    increment(&c);
    Some(RecoverSource::failed(ex()))
  }));
  probe.request(1);
  assert!(is::<TestError>(&probe.expect_error()));
  assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[test]
fn exhaust_retries_with_failed_future_source_and_then_fail() {
  let count = counter();
  let c = count.clone();
  let mut probe = run_failed(RecoverWithStage::with_retries(3, move |_| {
    increment(&c);
    Some(failed_future())
  }));
  probe.request(1);
  assert!(is::<TestError>(&probe.expect_error()));
  assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[test]
fn not_attempt_recovering_when_attempts_is_zero() {
  let mut probe =
    run_mapped(3, 3, ex, RecoverWithStage::with_retries(0, |_| Some(RecoverSource::from_vec(vec![22, 33]))));
  probe.request(100).expect_next_n([1, 2]);
  assert!(is::<TestError>(&probe.expect_error()));
}

#[test]
fn recover_infinitely_when_negative_minus_one_number_of_attempts_given() {
  let one_then_boom = mapped_graph(vec![1, 2], 2, ex);
  let fallback = one_then_boom.clone();
  let (mut probe, _) = LinearStreamProbe::<i32, i32>::from_source_stage(
    &one_then_boom,
    vec![Arc::new(RecoverWithStage::with_retries(-1, move |_| Some(fallback.clone())))],
    &Attributes::none(),
  );
  probe.request(5).expect_next_n([1, 1, 1, 1, 1]).cancel(None);
}

#[test]
fn recover_infinitely_when_negative_smaller_than_minus_one_number_of_attempts_given() {
  let one_then_boom = mapped_graph(vec![1, 2], 2, ex);
  let fallback = one_then_boom.clone();
  let (mut probe, _) = LinearStreamProbe::<i32, i32>::from_source_stage(
    &one_then_boom,
    vec![Arc::new(RecoverWithStage::with_retries(-10, move |_| Some(fallback.clone())))],
    &Attributes::none(),
  );
  probe.request(5).expect_next_n([1, 1, 1, 1, 1]).cancel(None);
}

#[test]
fn fail_correctly_when_materialization_of_recover_source_fails() {
  let outcome: Arc<Mutex<Option<Result<(), String>>>> = Arc::new(Mutex::new(None));
  let slot = outcome.clone();
  let sink = OnCompleteSink::<i32>::new(move |result| *slot.lock().unwrap() = Some(result.map_err(|e| e.to_string())));
  let recover = RecoverWithStage::<i32>::with_retries(1, |e: &StreamError| {
    is::<TestError>(e).then(|| RecoverSource::failing_materialization(StreamError::from_error(TestError("fail!"))))
  });
  let _probe = LinearStreamProbe::<i32, i32>::scripted_to_sink(
    vec![Err(StreamError::from_error(TestError("trigger")))],
    vec![Arc::new(recover)],
    &sink,
    &Attributes::none(),
  );
  assert_eq!(*outcome.lock().unwrap(), Some(Err(String::from("fail!"))));
}

#[test]
fn fail_when_failed_source_carries_an_exception_not_matched_by_the_partial_function() {
  let mut probe = run_failed(RecoverWithStage::with_retries(3, |e: &StreamError| {
    is::<TestError>(e).then(|| RecoverSource::failed(StreamError::from_error(IllegalArgumentException("ex2"))))
  }));
  probe.request(1);
  assert!(is::<IllegalArgumentException>(&probe.expect_error()));
}

#[test]
fn allow_exactly_one_retry_with_recover_with_retries_one() {
  let count = counter();
  let c = count.clone();
  run_failed(RecoverWithStage::with_retries(1, move |_| {
    increment(&c);
    Some(RecoverSource::single(42))
  }))
  .request(1)
  .expect_next(42)
  .expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[test]
fn fail_after_exactly_one_retry_with_failed_source_and_recover_with_retries_one() {
  let count = counter();
  let c = count.clone();
  let mut probe = run_failed(RecoverWithStage::with_retries(1, move |_| {
    increment(&c);
    Some(RecoverSource::failed(ex()))
  }));
  probe.request(1);
  assert!(is::<TestError>(&probe.expect_error()));
  assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[test]
fn recover_with_iterable_source_from_failed_source() {
  run_failed(RecoverWithStage::new(|_| Some(RecoverSource::from_vec(vec![1, 2, 3]))))
    .request(4)
    .expect_next_n([1, 2, 3])
    .expect_complete();
}

#[test]
fn terminate_after_set_number_of_retries_with_iterable_source() {
  let recover = RecoverWithStage::with_retries(2, |_| Some(mapped_graph(vec![11, 22, 33], 33, ex)));
  let mut probe = run_mapped(3, 3, ex, recover);
  probe.request(100).expect_next_n([1, 2]).expect_next_n([11, 22]).expect_next_n([11, 22]);
  assert!(is::<TestError>(&probe.expect_error()));
}

#[test]
fn recover_with_a_pending_future_source() {
  let promise = TestPromise::new();
  let pending = promise.clone();
  let system = StreamSystem::start();
  let probe = Source::<i32, _>::failed(ex())
    .via_stage(RecoverWithStage::new(move |_| {
      let pending = pending.clone();
      Some(RecoverSource::future(move || pending.future()))
    }))
    .run_with(&TestSink::probe(), &system)
    .expect("the stream runs");
  probe.request(1);
  sleep(dilated(Duration::from_millis(200)));
  probe.expect_no_message();
  promise.success(42);
  probe.expect_next(42).expect_complete();
}

#[test]
fn recover_infinitely_with_failed_source_when_negative_minus_one_number_of_attempts_given() {
  let count = counter();
  let c = count.clone();
  run_failed(RecoverWithStage::with_retries(-1, move |_| {
    Some(if increment(&c) < 100 { RecoverSource::failed(ex()) } else { RecoverSource::single(42) })
  }))
  .request(1)
  .expect_next(42)
  .expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 100);
}

#[test]
fn recover_infinitely_with_failed_future_source_when_negative_minus_one_number_of_attempts_given() {
  let count = counter();
  let c = count.clone();
  run_failed(RecoverWithStage::with_retries(-1, move |_| {
    Some(if increment(&c) < 100 { failed_future() } else { RecoverSource::single(42) })
  }))
  .request(1)
  .expect_next(42)
  .expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 100);
}

#[test]
fn count_retries_correctly_with_mixed_failed_source_and_failed_future_source() {
  let count = counter();
  let c = count.clone();
  run_failed(RecoverWithStage::with_retries(5, move |_| {
    let attempt = increment(&c);
    Some(if attempt >= 5 {
      RecoverSource::single(42)
    } else if attempt % 2 == 1 {
      RecoverSource::failed(ex())
    } else {
      failed_future()
    })
  }))
  .request(1)
  .expect_next(42)
  .expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 5);
}

fn failed_three_times_then(last: fn() -> RecoverSource<i32>) -> (RecoverWithStage<i32>, Arc<AtomicI32>) {
  let count = counter();
  let c = count.clone();
  let stage =
    RecoverWithStage::new(move |_| Some(if increment(&c) < 3 { RecoverSource::failed(ex()) } else { last() }));
  (stage, count)
}

#[test]
fn recover_with_failed_source_then_iterable_source() {
  let (stage, count) = failed_three_times_then(|| RecoverSource::from_vec(vec![10, 20, 30]));
  run_failed(stage).request(4).expect_next_n([10, 20, 30]).expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 3);
}

/// `FlowRecoverWithSpec.scala:582-599`.
#[test]
fn recover_with_failed_source_then_java_stream_source() {
  let (stage, count) = failed_three_times_then(|| RecoverSource::from_iterator(|| [10, 20].into_iter()));
  run_failed(stage).request(3).expect_next_n([10, 20]).expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[test]
fn recover_with_failed_source_then_empty_source() {
  let (stage, count) = failed_three_times_then(RecoverSource::empty);
  run_failed(stage).request(1).expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[test]
fn recover_with_failed_source_then_single_source() {
  let (stage, count) = failed_three_times_then(|| RecoverSource::single(99));
  run_failed(stage).request(1).expect_next(99).expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[test]
fn recover_with_failed_source_then_completed_future_source() {
  let (stage, count) = failed_three_times_then(|| completed_future(77));
  run_failed(stage).request(1).expect_next(77).expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[test]
fn recover_with_failed_source_carrying_different_exception_types() {
  let count = counter();
  let c = count.clone();
  // `case _: RuntimeException`: both `ex` and `ex2` (`IllegalStateException`) are runtime exceptions.
  let runtime = |e: &StreamError| is::<TestError>(e) || is::<IllegalStateException>(e);
  run_failed(RecoverWithStage::with_retries(5, move |e: &StreamError| {
    runtime(e).then(|| {
      if increment(&c) < 3 {
        RecoverSource::failed(StreamError::from_error(IllegalStateException("ex2")))
      } else {
        RecoverSource::single(42)
      }
    })
  }))
  .request(1)
  .expect_next(42)
  .expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[test]
fn recover_on_a_flow() {
  run_mapped(4, 3, ex, RecoverWithStage::new(|_| Some(RecoverSource::single(99))))
    .request(3)
    .expect_next_n([1, 2, 99])
    .expect_complete();
}

#[test]
fn recover_on_a_flow_with_failed_source_retries() {
  let count = counter();
  let c = count.clone();
  run_failed(RecoverWithStage::with_retries(5, move |_| {
    Some(if increment(&c) < 3 { RecoverSource::failed(ex()) } else { RecoverSource::single(42) })
  }))
  .request(1)
  .expect_next(42)
  .expect_complete();
  assert_eq!(count.load(Ordering::SeqCst), 3);
}
