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

//! Port of `stream-tests/.../scaladsl/FlowMapAsyncUnorderedSpec.scala` (`mapAsyncUnordered`, #1893).
//!
//! `Future { body }` on the dispatcher becomes a [`DispatchedFuture`]; futures held back by a
//! latch, a sleep or a timer thread become [`TestPromise`]s that the test completes.

extern crate fraktor_actor;

use std::{
  collections::BTreeSet,
  fmt,
  future::{ready, Future},
  mem,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_stream_kernel::{
  async_map::{map_async_unordered::MapAsyncUnorderedStage, StageFuture},
  async_time::StageTimerRegistry,
  kernel::{error::StreamError, supervision::SupervisionDecider},
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe, AsyncTimeSignal};
use fraktor_stream_testkit::testkit::{DispatchedFuture, TestPromise};

type Promises<T> = Arc<Mutex<Vec<TestPromise<T>>>>;
type Latches = Arc<Mutex<Vec<(i32, TestPromise<()>)>>>;

fn ms(millis: u64) -> Duration {
  Duration::from_millis(millis)
}

fn te(message: &str) -> StreamError {
  StreamError::from_message(message)
}

fn map_async_unordered<In, Out, Fut>(
  parallelism: i32,
  decider: SupervisionDecider,
  f: impl Fn(In) -> Result<Fut, StreamError> + Send + Sync + 'static,
) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain
where
  In: Send + 'static,
  Out: Send + 'static,
  Fut: Future<Output = Result<Out, StreamError>> + Send + 'static,
{
  move |chain| {
    chain.via(move |_id, i, o, _registry: &StageTimerRegistry| {
      MapAsyncUnorderedStage::new(parallelism, f).with_supervision_decider(decider).build_stage_logic(i, o).0
    })
  }
}

fn map_async_unordered_optional<In, Out, Fut>(
  parallelism: i32,
  f: impl Fn(In) -> Result<Fut, StreamError> + Send + Sync + 'static,
) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain
where
  In: Send + 'static,
  Out: Send + 'static,
  Fut: Future<Output = Result<Option<Out>, StreamError>> + Send + 'static,
{
  move |chain| {
    chain.via(move |_id, i, o, _registry: &StageTimerRegistry| {
      MapAsyncUnorderedStage::new_optional(parallelism, f).build_stage_logic(i, o).0
    })
  }
}

/// `runWith(Sink.seq)`: requests everything and collects the elements until completion.
fn run_seq<S: Send + 'static, T: fmt::Debug + PartialEq + Send + 'static>(probe: &mut AsyncTimeProbe<S, T>) -> Vec<T> {
  probe.request(u64::MAX / 2);
  let mut collected = Vec::new();
  loop {
    match probe.next_signal() {
      | Some(AsyncTimeSignal::Next(element)) => collected.push(element),
      | Some(AsyncTimeSignal::Complete) => return collected,
      | other => panic!("expected an element or completion, got {other:?}"),
    }
  }
}

fn stopping() -> SupervisionDecider {
  SupervisionDecider::stopping()
}

fn resuming() -> SupervisionDecider {
  SupervisionDecider::resuming()
}

fn elements<T>(range: impl IntoIterator<Item = T>) -> Vec<Result<T, StreamError>> {
  range.into_iter().map(Ok).collect()
}

fn boxed<T: Send + 'static>(future: impl Future<Output = Result<T, StreamError>> + Send + 'static) -> StageFuture<T> {
  Box::pin(future)
}

fn latched(promises: &Promises<i32>) -> StageFuture<i32> {
  let promise = TestPromise::new();
  let future = promise.future();
  promises.lock().expect("promises").push(promise);
  boxed(future)
}

fn expect_error_message<S: Send + 'static, T: fmt::Debug + PartialEq + Send + 'static>(
  probe: &mut AsyncTimeProbe<S, T>,
  message: &str,
) {
  loop {
    match probe.next_signal() {
      | Some(AsyncTimeSignal::Next(_)) => {},
      | Some(AsyncTimeSignal::Error(error)) => {
        assert_eq!(error.to_string(), message);
        return;
      },
      | other => panic!("expected the failure {message}, got {other:?}"),
    }
  }
}

fn expect_next_unordered(probe: &mut AsyncTimeProbe<i32, i32>, expected: &[i32]) {
  let mut got: Vec<i32> = (0..expected.len())
    .map(|_| match probe.next_signal() {
      | Some(AsyncTimeSignal::Next(element)) => element,
      | other => panic!("expected an element, got {other:?}"),
    })
    .collect();
  got.sort_unstable();
  assert_eq!(got, expected);
}

// A Flow with mapAsyncUnordered must: produce future elements in the order they are ready
#[test]
fn a_flow_with_map_async_unordered_must_produce_future_elements_in_the_order_they_are_ready() {
  let latch: Latches = Arc::default();
  let keep = latch.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=4),
    map_async_unordered(4, stopping(), move |n: i32| {
      let promise = TestPromise::new();
      let future = promise.future();
      keep.lock().expect("latch").push((n, promise));
      Ok(async move { future.await.map(|()| n) })
    }),
  );
  probe.request(5);
  let count_down = |n: i32| {
    let latches = latch.lock().expect("latch");
    latches.iter().find(|(key, _)| *key == n).expect("latch").1.success(());
  };
  count_down(2);
  probe.expect_next(2);
  count_down(4);
  probe.expect_next(4);
  count_down(3);
  probe.expect_next(3);
  count_down(1);
  probe.expect_next(1).expect_complete();
}

// A Flow with mapAsyncUnordered must: complete without requiring further demand (parallelism = 1)
#[test]
fn a_flow_with_map_async_unordered_must_complete_without_requiring_further_demand_parallelism_1() {
  AsyncTimeProbe::<i32, i32>::from_elements(
    elements([1]),
    map_async_unordered(1, stopping(), |v: i32| Ok(DispatchedFuture::successful(v))),
  )
  .request_next(1)
  .expect_complete();
}

// A Flow with mapAsyncUnordered must: complete without requiring further demand with already completed future (parallelism = 1)
#[test]
fn a_flow_with_map_async_unordered_must_complete_without_requiring_further_demand_with_already_completed_future_parallelism_1(
) {
  AsyncTimeProbe::<i32, i32>::from_elements(
    elements([1]),
    map_async_unordered(1, stopping(), |v: i32| Ok(ready(Ok(v)))),
  )
  .request_next(1)
  .expect_complete();
}

// A Flow with mapAsyncUnordered must: complete without requiring further demand (parallelism = 2)
#[test]
fn a_flow_with_map_async_unordered_must_complete_without_requiring_further_demand_parallelism_2() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements([1, 2]),
    map_async_unordered(2, stopping(), |v: i32| Ok(DispatchedFuture::successful(v))),
  );
  probe.request(2);
  expect_next_unordered(&mut probe, &[1, 2]);
  probe.expect_complete();
}

// A Flow with mapAsyncUnordered must: complete without requiring further demand with already completed future (parallelism = 2)
#[test]
fn a_flow_with_map_async_unordered_must_complete_without_requiring_further_demand_with_already_completed_future_parallelism_2(
) {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements([1, 2]),
    map_async_unordered(2, stopping(), |v: i32| Ok(ready(Ok(v)))),
  );
  probe.request(2);
  expect_next_unordered(&mut probe, &[1, 2]);
  probe.expect_complete();
}

// A Flow with mapAsyncUnordered must: not run more futures than requested elements
#[test]
fn a_flow_with_map_async_unordered_must_not_run_more_futures_than_requested_elements() {
  let started: Arc<Mutex<Vec<i32>>> = Arc::default();
  let keep = started.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=20),
    map_async_unordered(4, stopping(), move |n: i32| {
      keep.lock().expect("started").push(n);
      if n % 3 == 0 {
        Ok(boxed(ready(Ok(n))))
      } else {
        Ok(boxed(DispatchedFuture::successful(n)))
      }
    }),
  );
  let take = || {
    let mut got = mem::take(&mut *started.lock().expect("started"));
    got.sort_unstable();
    got
  };
  probe.expect_no_message(ms(200));
  assert_eq!(take(), Vec::<i32>::new());
  probe.request(1);
  let mut got = BTreeSet::new();
  match probe.next_signal() {
    | Some(AsyncTimeSignal::Next(element)) => got.insert(element),
    | other => panic!("expected an element, got {other:?}"),
  };
  assert_eq!(take(), vec![1, 2, 3, 4, 5]);
  probe.advance(ms(500));
  assert_eq!(take(), Vec::<i32>::new());
  probe.request(25);
  assert_eq!(take(), (6..=20).collect::<Vec<_>>());
  for _ in 2..=20 {
    match probe.next_signal() {
      | Some(AsyncTimeSignal::Next(element)) => got.insert(element),
      | other => panic!("expected an element, got {other:?}"),
    };
  }
  assert_eq!(got, (1..=20).collect::<BTreeSet<_>>());
  probe.expect_complete();
}

// A Flow with mapAsyncUnordered must: signal future failure
#[test]
fn a_flow_with_map_async_unordered_must_signal_future_failure() {
  let latch: Promises<i32> = Arc::default();
  let keep = latch.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async_unordered(4, stopping(), move |n: i32| {
      if n == 3 {
        Ok(boxed(DispatchedFuture::<i32>::failed(te("err1"))))
      } else {
        Ok(latched(&keep))
      }
    }),
  );
  probe.request(10);
  expect_error_message(&mut probe, "err1");
  latch.lock().expect("latch").iter().for_each(|promise| promise.success(0));
}

// A Flow with mapAsyncUnordered must: signal future failure asap
#[test]
fn a_flow_with_map_async_unordered_must_signal_future_failure_asap() {
  // The upstream is slow after the first element: the failure must not wait for it.
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(map_async_unordered(4, stopping(), |n: i32| {
    if n == 1 {
      Ok(boxed(ready(Err(te("err1")))))
    } else {
      Ok(boxed(ready(Ok(n))))
    }
  }));
  probe.request(u64::MAX / 2);
  probe.send_next(1);
  expect_error_message(&mut probe, "err1");
}

// A Flow with mapAsyncUnordered must: signal error from mapAsyncUnordered
#[test]
fn a_flow_with_map_async_unordered_must_signal_error_from_map_async_unordered() {
  let latch: Promises<i32> = Arc::default();
  let keep = latch.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async_unordered(4, stopping(), move |n: i32| if n == 3 { Err(te("err2")) } else { Ok(latched(&keep)) }),
  );
  probe.request(10);
  expect_error_message(&mut probe, "err2");
  latch.lock().expect("latch").iter().for_each(|promise| promise.success(0));
}

// A Flow with mapAsyncUnordered must: resume after future failure
#[test]
fn a_flow_with_map_async_unordered_must_resume_after_future_failure() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async_unordered(4, resuming(), |n: i32| Ok(DispatchedFuture::of(if n == 3 { Err(te("err3")) } else { Ok(n) }))),
  );
  probe.request(10);
  expect_next_unordered(&mut probe, &[1, 2, 4, 5]);
  probe.expect_complete();
}

// A Flow with mapAsyncUnordered must: resume after multiple failures
#[test]
fn a_flow_with_map_async_unordered_must_resume_after_multiple_failures() {
  let futures: Vec<Result<Result<String, StreamError>, StreamError>> =
    (1..=5).map(|n| Err(te(&format!("failure{n}")))).chain([Ok("happy!".to_string())]).map(Ok).collect();
  let mut probe = AsyncTimeProbe::<Result<String, StreamError>, String>::from_elements(
    futures,
    map_async_unordered(2, resuming(), |outcome: Result<String, StreamError>| Ok(ready(outcome))),
  );
  // `Sink.head`
  probe.request(1).expect_next("happy!".to_string());
}

// A Flow with mapAsyncUnordered must: finish after future failure
#[test]
fn a_flow_with_map_async_unordered_must_finish_after_future_failure() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=3),
    map_async_unordered(1, resuming(), |n: i32| {
      Ok(DispatchedFuture::of(if n == 3 { Err(te("err3b")) } else { Ok(n) }))
    }),
  );
  // `.grouped(10).runWith(Sink.head)`
  probe.request(u64::MAX / 2).expect_next_n([1, 2]).expect_complete();
}

// A Flow with mapAsyncUnordered must: resume when mapAsyncUnordered throws
#[test]
fn a_flow_with_map_async_unordered_must_resume_when_map_async_unordered_throws() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async_unordered(
      4,
      resuming(),
      |n: i32| if n == 3 { Err(te("err4")) } else { Ok(DispatchedFuture::successful(n)) },
    ),
  );
  probe.request(10);
  expect_next_unordered(&mut probe, &[1, 2, 4, 5]);
  probe.expect_complete();
}

// A panic is Rust's thrown exception: in `f` it is a failure to produce the future, and while the
// future is polled it is a failed future.

/// `Future { throw ... }` on the dispatcher: pending first, then panics when it is polled again.
async fn panics_later(element: i32) -> Result<i32, StreamError> {
  let element = DispatchedFuture::successful(element).await?;
  assert!(element != 3, "err5");
  Ok(element)
}

// A Flow with mapAsyncUnordered must: resume when mapAsyncUnordered throws (thrown, not returned)
#[test]
fn a_flow_with_map_async_unordered_must_resume_when_map_async_unordered_panics() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async_unordered(4, resuming(), |n: i32| {
      assert!(n != 3, "err4");
      Ok(DispatchedFuture::successful(n))
    }),
  );
  probe.request(10);
  expect_next_unordered(&mut probe, &[1, 2, 4, 5]);
  probe.expect_complete();
}

// A Flow with mapAsyncUnordered must: resume after future failure (thrown in the body of the future)
#[test]
fn a_flow_with_map_async_unordered_must_resume_after_a_future_panics() {
  let mut later = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async_unordered(4, resuming(), |n: i32| Ok(panics_later(n))),
  );
  later.request(10);
  expect_next_unordered(&mut later, &[1, 2, 4, 5]);
  later.expect_complete();
  let mut at_once = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async_unordered(4, resuming(), |n: i32| {
      Ok(async move {
        assert!(n != 3, "err5");
        Ok(n)
      })
    }),
  );
  at_once.request(10);
  expect_next_unordered(&mut at_once, &[1, 2, 4, 5]);
  at_once.expect_complete();
}

// A Flow with mapAsyncUnordered must: signal error from mapAsyncUnordered (thrown, not returned)
#[test]
fn a_flow_with_map_async_unordered_must_signal_a_panic_once_the_decider_stops() {
  let decided = Arc::new(AtomicUsize::new(0));
  let count = decided.clone();
  let decider = SupervisionDecider::on_error_continue(
    move |_error| {
      count.fetch_add(1, Ordering::SeqCst);
      false
    },
    |_error| {},
  );
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async_unordered(1, decider.clone(), |n: i32| {
      assert!(n != 3, "err4");
      Ok(DispatchedFuture::successful(n))
    }),
  );
  probe.request(10);
  expect_error_message(&mut probe, "err4");
  assert_eq!(decided.load(Ordering::SeqCst), 1);
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async_unordered(1, decider, |n: i32| Ok(panics_later(n))),
  );
  probe.request(10);
  expect_error_message(&mut probe, "err5");
  assert_eq!(decided.load(Ordering::SeqCst), 2);
}

// A Flow with mapAsyncUnordered must: handle cancel properly
#[test]
fn a_flow_with_map_async_unordered_must_handle_cancel_properly() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(map_async_unordered(4, stopping(), |n: i32| Ok(ready(Ok(n)))));
  assert!(probe.upstream_has_room(), "the upstream subscription is requested");
  probe.cancel();
  probe.expect_cancellation();
}

// A Flow with mapAsyncUnordered must: not run more futures than configured
#[test]
fn a_flow_with_map_async_unordered_must_not_run_more_futures_than_configured() {
  const PARALLELISM: usize = 8;
  const N: i32 = 10_000;
  let counter = Arc::new(AtomicUsize::new(0));
  let queue: Promises<i32> = Arc::default();
  let (keep_counter, keep_queue) = (counter.clone(), queue.clone());
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=N),
    map_async_unordered(PARALLELISM as i32, stopping(), move |_n: i32| {
      if keep_counter.fetch_add(1, Ordering::SeqCst) + 1 > PARALLELISM {
        Ok(boxed(ready(Err(te("parallelism exceeded")))))
      } else {
        Ok(latched(&keep_queue))
      }
    }),
  );
  probe.request(u64::MAX / 2);
  // The timer thread: completes the queued promises one after another, oldest first.
  let mut count = 0;
  let mut received = 0;
  loop {
    probe.settle();
    received += probe.received_elements().len();
    let next = {
      let mut queue = queue.lock().expect("queue");
      if queue.is_empty() {
        None
      } else {
        Some(queue.remove(0))
      }
    };
    let Some(promise) = next else { break };
    counter.fetch_sub(1, Ordering::SeqCst);
    promise.success(count);
    count += 1;
  }
  // `runFold(0)((c, _) => c + 1)`
  assert_eq!(received, N as usize);
  probe.expect_complete();
}

// A future completed with Pekko's `null` completes here with `None` (`new_optional`).

// A Flow with mapAsyncUnordered must: ignore element when future is completed with null
#[test]
fn a_flow_with_map_async_unordered_must_ignore_element_when_future_is_completed_with_null() {
  let mut probe = AsyncTimeProbe::<i32, String>::from_elements(
    elements([1, 2, 3]),
    map_async_unordered_optional(2, |n: i32| Ok(ready(Ok(if n == 2 { None } else { Some(n.to_string()) })))),
  );
  let mut result = run_seq(&mut probe);
  result.sort();
  assert_eq!(result, vec!["1", "3"]);
}

// A Flow with mapAsyncUnordered must: continue emitting after a sequence of nulls
#[test]
fn a_flow_with_map_async_unordered_must_continue_emitting_after_a_sequence_of_nulls() {
  let mut probe = AsyncTimeProbe::<i32, String>::from_elements(
    elements(0..=102),
    map_async_unordered_optional(3, |value: i32| {
      Ok(ready(Ok(if value == 0 || value >= 100 { Some(value.to_string()) } else { None })))
    }),
  );
  let mut result = run_seq(&mut probe);
  result.sort();
  assert_eq!(result, vec!["0", "100", "101", "102"]);
}

// A Flow with mapAsyncUnordered must: complete without emitting any element after a sequence of nulls only
#[test]
fn a_flow_with_map_async_unordered_must_complete_without_emitting_any_element_after_a_sequence_of_nulls_only() {
  let mut probe = AsyncTimeProbe::<i32, String>::from_elements(
    elements(0..=200),
    map_async_unordered_optional(3, |_value: i32| Ok(ready(Ok(None::<String>)))),
  );
  assert!(run_seq(&mut probe).is_empty());
}

// A Flow with mapAsyncUnordered must: complete stage if future with null result is completed last
#[test]
fn a_flow_with_map_async_unordered_must_complete_stage_if_future_with_null_result_is_completed_last() {
  // The future of 2 waits for a latch that the other two elements count down.
  let latch = Arc::new(AtomicUsize::new(0));
  let held: Arc<Mutex<Option<TestPromise<Option<String>>>>> = Arc::default();
  let (keep_latch, keep_held) = (latch.clone(), held.clone());
  let mut probe = AsyncTimeProbe::<i32, String>::from_elements(
    elements([1, 2, 3]),
    map_async_unordered_optional(2, move |n: i32| {
      if n == 2 {
        let promise = TestPromise::new();
        let future = promise.future();
        *keep_held.lock().expect("held") = Some(promise);
        Ok(boxed(future))
      } else {
        keep_latch.fetch_add(1, Ordering::SeqCst);
        Ok(boxed(ready(Ok(Some(n.to_string())))))
      }
    }),
  );
  probe.request(u64::MAX / 2);
  assert_eq!(latch.load(Ordering::SeqCst), 2, "both other elements counted the latch down");
  held.lock().expect("held").take().expect("the future of 2").success(None);
  let mut result = run_seq(&mut probe);
  result.sort();
  assert_eq!(result, vec!["1", "3"]);
}
