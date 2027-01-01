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

//! Port of `stream-tests/.../scaladsl/FlowScanAsyncSpec.scala` (`scanAsync`, #75).
//!
//! `Future(body)` on the dispatcher becomes a [`DispatchedFuture`], which completes through the
//! stage's async callback; a `Promise` or a delayed future becomes a [`TestPromise`] that the test
//! completes in the order the original exercises. The original's `null` element is a future
//! completed with `None` (`ScanAsyncStage::new_optional`).

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  future::{ready, Future},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  async_map::ScanAsyncStage, async_time::StageTimerRegistry, error::StreamError, supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe, AsyncTimeSignal};
use fraktor_stream_testkit::testkit::{DispatchedFuture, TestPromise};

/// The sums still to emit, each with the promise that completes it after the delay.
type Delayed = Arc<Mutex<Vec<(i32, TestPromise<i32>)>>>;

const ELEMENT_MUST_NOT_BE_NULL: &str = "Element must not be null, rule 2.13";

fn ms(millis: u64) -> Duration {
  Duration::from_millis(millis)
}

/// `TE` (`Utils.scala:31`).
#[derive(Debug)]
struct Te(&'static str);

impl fmt::Display for Te {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Te {}

fn te(message: &'static str) -> StreamError {
  StreamError::from_error(Te(message))
}

fn scan_async<In, Out, Fut>(
  zero: Out,
  decider: SupervisionDecider,
  f: impl Fn(Out, In) -> Result<Fut, StreamError> + Send + Sync + 'static,
) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain
where
  In: Send + 'static,
  Out: Clone + Send + Sync + 'static,
  Fut: Future<Output = Result<Out, StreamError>> + Send + 'static,
{
  move |chain| {
    chain.via(move |_id, i, o, _registry: &StageTimerRegistry| {
      ScanAsyncStage::new(zero, f).with_supervision_decider(decider).build_stage_logic(i, o)
    })
  }
}

/// `Flow[Int].scanAsync(0)((acc, next) => Future(acc + next))`.
fn sum_scan_flow() -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  scan_async(0, SupervisionDecider::stopping(), |acc: i32, next: i32| Ok(DispatchedFuture::successful(acc + next)))
}

fn elements<T>(range: impl IntoIterator<Item = T>) -> Vec<Result<T, StreamError>> {
  range.into_iter().map(Ok).collect()
}

fn expect_error_message<S: Send + 'static, T: fmt::Debug + PartialEq + Send + 'static>(
  probe: &mut AsyncTimeProbe<S, T>,
  message: &str,
) {
  match probe.next_signal() {
    | Some(AsyncTimeSignal::Error(error)) => assert_eq!(error.to_string(), message),
    | other => panic!("expected the failure {message}, got {other:?}"),
  }
}

/// `expectError(expected)`.
fn expect_error<S: Send + 'static>(probe: &mut AsyncTimeProbe<S, i32>, expected: &StreamError) {
  match probe.next_signal() {
    | Some(AsyncTimeSignal::Error(error)) => {
      assert!(error.same_instance(expected), "expected {expected:?}, got {error:?}");
    },
    | other => panic!("expected the failure {expected:?}, got {other:?}"),
  }
}

/// `whenFailedScan`: the scan function itself fails for a negative element.
fn when_failed_scan(
  elements_in: &[i32],
  zero: i32,
  error: &StreamError,
  decider: SupervisionDecider,
) -> AsyncTimeProbe<i32, i32> {
  let error = error.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(elements_in.to_vec()),
    scan_async(zero, decider, move |acc: i32, next: i32| {
      if next >= 0 {
        Ok(DispatchedFuture::successful(acc + next))
      } else {
        Err(error.clone())
      }
    }),
  );
  probe.request(elements_in.len() as u64 + 1).expect_next(zero);
  probe
}

/// `whenFailedFuture`: the future fails for a negative element.
fn when_failed_future(
  elements_in: &[i32],
  zero: i32,
  error: &StreamError,
  decider: SupervisionDecider,
) -> AsyncTimeProbe<i32, i32> {
  let error = error.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(elements_in.to_vec()),
    scan_async(zero, decider, move |acc: i32, next: i32| {
      Ok(DispatchedFuture::of(if next >= 0 { Ok(acc + next) } else { Err(error.clone()) }))
    }),
  );
  probe.request(elements_in.len() as u64 + 1).expect_next(zero);
  probe
}

/// `whenEventualFuture`: element `n` maps to the future of `promises[n]`.
fn when_eventual_future(
  promises: &[TestPromise<i32>],
  zero: i32,
  decider: SupervisionDecider,
) -> AsyncTimeProbe<i32, i32> {
  let promises = promises.to_vec();
  let count = promises.len() as u64;
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(scan_async(zero, decider, move |_acc: i32, next: i32| {
    Ok(promises[usize::try_from(next).expect("an index")].future())
  }));
  probe.request(count + 1);
  probe
}

fn completed_then_open() -> Vec<TestPromise<i32>> {
  let first = TestPromise::new();
  first.success(1);
  vec![first, TestPromise::new()]
}

// A ScanAsync must: work with a empty source
#[test]
fn a_scan_async_must_work_with_a_empty_source() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(Vec::new(), sum_scan_flow());
  probe.request(1).expect_next(0);
}

// A ScanAsync must: complete after zero-element has been consumed
#[test]
fn a_scan_async_must_complete_after_zero_element_has_been_consumed() {
  let mut probe =
    AsyncTimeProbe::<i32, i32>::manual(scan_async(0, SupervisionDecider::stopping(), |acc: i32, n: i32| {
      Ok(ready(Ok(acc + n)))
    }));
  probe.request(10).expect_next(0);
  probe.send_complete().expect_complete();
}

// A ScanAsync must: complete after stream has been consumed and pending futures resolved
#[test]
fn a_scan_async_must_complete_after_stream_has_been_consumed_and_pending_futures_resolved() {
  let mut probe =
    AsyncTimeProbe::<i32, i32>::manual(scan_async(0, SupervisionDecider::stopping(), |acc: i32, n: i32| {
      Ok(ready(Ok(acc + n)))
    }));
  probe.send_next(1);
  probe.request(10).expect_next(0).expect_next(1);
  probe.send_complete().expect_complete();
}

// A ScanAsync must: fail after zero-element has been consumed
#[test]
fn a_scan_async_must_fail_after_zero_element_has_been_consumed() {
  let mut probe =
    AsyncTimeProbe::<i32, i32>::manual(scan_async(0, SupervisionDecider::stopping(), |acc: i32, n: i32| {
      Ok(ready(Ok(acc + n)))
    }));
  probe.request(10).expect_next(0);
  let bang = te("bang");
  probe.send_error(bang.clone());
  expect_error(&mut probe, &bang);
}

// A ScanAsync must: work with a single source
#[test]
fn a_scan_async_must_work_with_a_single_source() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(elements([1]), sum_scan_flow());
  probe.request(2).expect_next(0).expect_next(1).expect_complete();
}

// A ScanAsync must: work with a large source
#[test]
fn a_scan_async_must_work_with_a_large_source() {
  let mut probe = AsyncTimeProbe::<i64, i64>::from_elements(
    elements(1..=100_000_i64),
    scan_async(0_i64, SupervisionDecider::stopping(), |acc: i64, n: i64| Ok(DispatchedFuture::successful(acc + n))),
  );
  probe.request(u64::MAX / 2);
  let mut last = None;
  loop {
    match probe.next_signal() {
      | Some(AsyncTimeSignal::Next(element)) => last = Some(element),
      | Some(AsyncTimeSignal::Complete) => break,
      | other => panic!("expected an element or completion, got {other:?}"),
    }
  }
  assert_eq!(last, Some((1..=100_000_i64).sum()));
}

// A ScanAsync must: work with slow futures
#[test]
fn a_scan_async_must_work_with_slow_futures() {
  // `pattern.after(500.millis)` becomes a promise the test completes after the delay.
  let delayed: Delayed = Arc::default();
  let keep = delayed.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements([1, 1]),
    scan_async(0, SupervisionDecider::stopping(), move |acc: i32, n: i32| {
      let promise = TestPromise::new();
      let future = promise.future();
      keep.lock().expect("delayed").push((acc + n, promise));
      Ok(future)
    }),
  );
  probe.request(3).expect_next(0);
  for expected in [1, 2] {
    probe.expect_no_message(ms(100));
    let (sum, promise) = delayed.lock().expect("delayed").remove(0);
    promise.success(sum);
    probe.settle().expect_next(expected);
  }
  probe.expect_complete();
}

// A ScanAsync must: throw error with a failed source
#[test]
fn a_scan_async_must_throw_error_with_a_failed_source() {
  let expected = te("failed source");
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(vec![Err(expected.clone())], sum_scan_flow());
  probe.request(2);
  // `expectNextOrError(0, expected)`. When the zero element comes first, the failure has to follow it.
  match probe.next_signal() {
    | Some(AsyncTimeSignal::Next(0)) => expect_error(&mut probe, &expected),
    | Some(AsyncTimeSignal::Error(error)) => {
      assert!(error.same_instance(&expected), "expected {expected:?}, got {error:?}");
    },
    | other => panic!("expected the zero element or the failure, got {other:?}"),
  }
}

// under "A ScanAsync must with the restarting decider should"
// "skip error values with a failed scan"
#[test]
fn a_scan_async_with_the_restarting_decider_should_skip_error_values_with_a_failed_scan() {
  when_failed_scan(&[1, -1, 1], 0, &te("non fatal exception"), SupervisionDecider::restarting())
    .expect_next(1)
    .expect_next(1)
    .expect_complete();
}

// under "A ScanAsync must with the restarting decider should"
// "emit zero with a failed future"
#[test]
fn a_scan_async_with_the_restarting_decider_should_emit_zero_with_a_failed_future() {
  when_failed_future(&[1, -1, 1], 0, &te("non fatal exception"), SupervisionDecider::restarting())
    .expect_next(1)
    .expect_next(1)
    .expect_complete();
}

// under "A ScanAsync must with the restarting decider should"
// "skip error values and handle stage completion after future get resolved"
#[test]
fn a_scan_async_with_the_restarting_decider_should_complete_after_the_failed_future_resolved() {
  let promises = completed_then_open();
  let mut probe = when_eventual_future(&promises, 0, SupervisionDecider::restarting());
  probe.send_next(0).expect_next(0).expect_next(1);
  probe.send_next(1);
  promises[1].failure(te("bang"));
  probe.settle().send_complete().expect_complete();
}

// under "A ScanAsync must with the restarting decider should"
// "skip error values and handle stage completion before future get resolved"
#[test]
fn a_scan_async_with_the_restarting_decider_should_complete_before_the_failed_future_resolved() {
  let promises = completed_then_open();
  let mut probe = when_eventual_future(&promises, 0, SupervisionDecider::restarting());
  probe.send_next(0).expect_next(0).expect_next(1);
  probe.send_next(1).send_complete();
  promises[1].failure(te("bang"));
  probe.settle().expect_complete();
}

// under "A ScanAsync must with the resuming decider should"
// "skip values with a failed scan"
#[test]
fn a_scan_async_with_the_resuming_decider_should_skip_values_with_a_failed_scan() {
  when_failed_scan(&[1, -1, 1], 0, &te("non fatal exception"), SupervisionDecider::resuming())
    .expect_next(1)
    .expect_next(2)
    .expect_complete();
}

// under "A ScanAsync must with the resuming decider should"
// "skip values with a failed future"
#[test]
fn a_scan_async_with_the_resuming_decider_should_skip_values_with_a_failed_future() {
  when_failed_future(&[1, -1, 1], 0, &te("non fatal exception"), SupervisionDecider::resuming())
    .expect_next(1)
    .expect_next(2)
    .expect_complete();
}

// under "A ScanAsync must with the resuming decider should"
// "skip error values and handle stage completion after future get resolved"
#[test]
fn a_scan_async_with_the_resuming_decider_should_complete_after_the_failed_future_resolved() {
  let promises = completed_then_open();
  let mut probe = when_eventual_future(&promises, 0, SupervisionDecider::resuming());
  probe.send_next(0).expect_next(0).expect_next(1);
  probe.send_next(1);
  promises[1].failure(te("bang"));
  probe.settle().send_complete().expect_complete();
}

// under "A ScanAsync must with the resuming decider should"
// "skip error values and handle stage completion before future get resolved"
#[test]
fn a_scan_async_with_the_resuming_decider_should_complete_before_the_failed_future_resolved() {
  let promises = completed_then_open();
  let mut probe = when_eventual_future(&promises, 0, SupervisionDecider::resuming());
  probe.send_next(0).expect_next(0).expect_next(1);
  probe.send_next(1).send_complete();
  promises[1].failure(te("bang"));
  probe.settle().expect_complete();
}

// under "A ScanAsync must with the stopping decider should"
// "throw error with a failed scan function"
#[test]
fn a_scan_async_with_the_stopping_decider_should_throw_error_with_a_failed_scan_function() {
  let expected = te("failed scan function");
  let mut probe = when_failed_scan(&[-1], 0, &expected, SupervisionDecider::stopping());
  expect_error(&mut probe, &expected);
}

// under "A ScanAsync must with the stopping decider should"
// "throw error with a failed future"
#[test]
fn a_scan_async_with_the_stopping_decider_should_throw_error_with_a_failed_future() {
  let expected = te("failed future generated from scan function");
  let mut probe = when_failed_future(&[-1], 0, &expected, SupervisionDecider::stopping());
  expect_error(&mut probe, &expected);
}

// under "A ScanAsync must with the stopping decider should"
// "throw error with a null element"
#[test]
fn a_scan_async_with_the_stopping_decider_should_throw_error_with_a_null_element() {
  let mut probe =
    AsyncTimeProbe::<String, String>::from_elements(elements([String::from("null")]), |chain: AsyncTimeChain| {
      chain.via(|_id, i, o, _registry: &StageTimerRegistry| {
        ScanAsyncStage::new_optional(String::new(), |_acc: String, next: String| {
          Ok(DispatchedFuture::successful(if next == "null" { None } else { Some(next) }))
        })
        .build_stage_logic(i, o)
      })
    });
  probe.request(2).expect_next(String::new());
  expect_error_message(&mut probe, ELEMENT_MUST_NOT_BE_NULL);
}
