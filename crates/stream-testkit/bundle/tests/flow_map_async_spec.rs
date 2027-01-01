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

//! Port of `stream-tests/.../scaladsl/FlowMapAsyncSpec.scala` (`mapAsync`, #1893).
//!
//! `Future { body }` on the dispatcher becomes a [`DispatchedFuture`], which completes through
//! the stage's async callback; futures held back by a latch, a sleep or a timer thread become
//! [`TestPromise`]s that the test completes in the order the original exercises.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  future::{ready, Future},
  mem,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  async_map::{map_async::MapAsyncStage, StageFuture},
  async_time::StageTimerRegistry,
  error::StreamError,
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe, AsyncTimeSignal};
use fraktor_stream_testkit::testkit::{DispatchedFuture, TestPromise};

type Promises<T> = Arc<Mutex<Vec<TestPromise<T>>>>;
type PromiseInput = Vec<Result<TestPromise<String>, StreamError>>;

fn ms(millis: u64) -> Duration {
  Duration::from_millis(millis)
}

/// `TE` (`Utils.scala:31`).
#[derive(Debug)]
struct Te(String);

impl fmt::Display for Te {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl Error for Te {}

fn te(message: &str) -> StreamError {
  StreamError::from_error(Te(message.into()))
}

fn map_async<In, Out, Fut>(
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
      MapAsyncStage::new(parallelism, f).unwrap().with_supervision_decider(decider).build_stage_logic(i, o).0
    })
  }
}

fn map_async_optional<In, Out, Fut>(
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
      MapAsyncStage::new_optional(parallelism, f).unwrap().build_stage_logic(i, o).0
    })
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

fn latched(promises: &Promises<i32>) -> StageFuture<i32> {
  let promise = TestPromise::new();
  let future = promise.future();
  promises.lock().expect("promises").push(promise);
  boxed(future)
}

// A Flow with mapAsync must: produce future elements
#[test]
fn a_flow_with_map_async_must_produce_future_elements() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=3),
    map_async(4, stopping(), |n: i32| Ok(DispatchedFuture::successful(n))),
  );
  probe.request(2).expect_next(1).expect_next(2);
  probe.expect_no_message(ms(200));
  probe.request(2).expect_next(3).expect_complete();
}

// A Flow with mapAsync must: produce future elements in order
#[test]
fn a_flow_with_map_async_must_produce_future_elements_in_order() {
  let promises: Promises<()> = Arc::default();
  let keep = promises.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=50),
    map_async(4, stopping(), move |n: i32| {
      if n % 3 == 0 {
        Ok(boxed(ready(Ok(n))))
      } else {
        let promise = TestPromise::new();
        let future = promise.future();
        keep.lock().expect("promises").push(promise);
        Ok(boxed(async move { future.await.map(|()| n) }))
      }
    }),
  );
  probe.request(1000);
  // The sleeping futures finish in any order: complete the latest first.
  let mut received = Vec::new();
  while received.len() < 50 {
    let waiting: Vec<TestPromise<()>> = promises.lock().expect("promises").drain(..).rev().collect();
    waiting.iter().for_each(|promise| promise.success(()));
    probe.settle();
    received.extend(probe.received_elements());
    assert!(!waiting.is_empty() || received.len() == 50, "the stream stalled at {received:?}");
  }
  assert_eq!(received, (1..=50).collect::<Vec<_>>());
  probe.expect_complete();
}

// A Flow with mapAsync must: not run more futures than requested parallelism
#[test]
fn a_flow_with_map_async_must_not_run_more_futures_than_requested_parallelism() {
  let started: Arc<Mutex<Vec<i32>>> = Arc::default();
  let keep = started.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=20),
    map_async(8, stopping(), move |n: i32| {
      keep.lock().expect("started").push(n);
      Ok(DispatchedFuture::successful(n))
    }),
  );
  let take = |expected: Vec<i32>| {
    let mut got = mem::take(&mut *started.lock().expect("started"));
    got.sort_unstable();
    assert_eq!(got, expected);
  };
  // The original's `expectNoMessage` watches the side probe, not the subscriber.
  probe.advance(ms(500));
  take(vec![]);
  probe.request(1).advance(ms(500));
  take((1..=9).collect());
  probe.request(2).advance(ms(500));
  take(vec![10, 11]);
  probe.request(10).advance(ms(200));
  take((12..=20).collect());
  assert_eq!(probe.received_elements(), (1..=13).collect::<Vec<_>>());
  probe.expect_no_message(ms(200));
}

// A Flow with mapAsync must: signal future already failed
#[test]
fn a_flow_with_map_async_must_signal_future_already_failed() {
  let latch: Promises<i32> = Arc::default();
  let keep = latch.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async(4, stopping(), move |n: i32| if n == 3 { Ok(boxed(ready(Err(te("err1"))))) } else { Ok(latched(&keep)) }),
  );
  probe.request(10);
  expect_error_message(&mut probe, "err1");
  latch.lock().expect("latch").iter().for_each(|promise| promise.success(0));
}

// A Flow with mapAsync must: signal future failure
#[test]
fn a_flow_with_map_async_must_signal_future_failure() {
  let latch: Promises<i32> = Arc::default();
  let keep = latch.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async(4, stopping(), move |n: i32| {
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

// A Flow with mapAsync must: signal future failure asap
#[test]
fn a_flow_with_map_async_must_signal_future_failure_asap() {
  // The upstream is slow after the first element: the failure must not wait for it.
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(map_async(4, stopping(), |n: i32| {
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

fn mid_stream_promises() -> (Vec<TestPromise<String>>, PromiseInput) {
  let promises: Vec<TestPromise<String>> = (0..6).map(|_| TestPromise::new()).collect();
  let input = promises.iter().cloned().map(Ok).collect();
  (promises, input)
}

// A Flow with mapAsync must: a failure mid-stream MUST cause a failure ASAP (stopping strategy)
#[test]
fn a_flow_with_map_async_must_cause_a_failure_asap_on_a_failure_mid_stream_stopping_strategy() {
  let (p, input) = mid_stream_promises();
  let mut probe = AsyncTimeProbe::<TestPromise<String>, String>::from_elements(
    input,
    map_async(5, stopping(), |promise: TestPromise<String>| {
      let future = promise.future();
      Ok(async move { future.await.map(|s| s.to_uppercase()) })
    }),
  );
  probe.request(100);
  // Placing the completions here exposes a race between the failure at C and later elements.
  p[0].success("a".into());
  p[1].success("b".into());
  p[2].failure(StreamError::from_message("Boom at C"));
  p[3].success("d".into());
  p[4].success("e".into());
  p[5].success("f".into());
  let mut seen = Vec::new();
  loop {
    match probe.next_signal() {
      | Some(AsyncTimeSignal::Error(error)) => {
        assert_eq!(error.to_string(), "Boom at C");
        break;
      },
      | Some(AsyncTimeSignal::Next(element)) => seen.push(element),
      | other => panic!("unexpected {other:?}"),
    }
  }
  assert!(
    ["A", "B"].starts_with(&seen.iter().map(String::as_str).collect::<Vec<_>>()),
    "got {seen:?} before the failure"
  );
}

// A Flow with mapAsync must: a failure mid-stream must skip element with resume strategy
#[test]
fn a_flow_with_map_async_must_skip_element_with_resume_strategy_on_a_failure_mid_stream() {
  let (p, input) = mid_stream_promises();
  let mut probe = AsyncTimeProbe::<TestPromise<String>, String>::from_elements(
    input,
    map_async(5, resuming(), |promise: TestPromise<String>| Ok(promise.future())),
  );
  probe.request(u64::MAX / 2);
  // The problematic ordering:
  p[0].success("a".into());
  p[1].success("b".into());
  p[3].success("d".into());
  p[4].success("e".into());
  p[5].success("f".into());
  p[2].failure(StreamError::from_message("Booom!"));
  assert_eq!(run_seq(&mut probe), vec!["a", "b", /* no c */ "d", "e", "f"]);
}

// A Flow with mapAsync must: signal error from mapAsync
#[test]
fn a_flow_with_map_async_must_signal_error_from_map_async() {
  let latch: Promises<i32> = Arc::default();
  let keep = latch.clone();
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async(4, stopping(), move |n: i32| if n == 3 { Err(te("err2")) } else { Ok(latched(&keep)) }),
  );
  probe.request(10);
  expect_error_message(&mut probe, "err2");
  latch.lock().expect("latch").iter().for_each(|promise| promise.success(0));
}

// A Flow with mapAsync must: resume after future failure
#[test]
fn a_flow_with_map_async_must_resume_after_future_failure() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async(4, resuming(), |n: i32| Ok(DispatchedFuture::of(if n == 3 { Err(te("err3")) } else { Ok(n) }))),
  );
  probe.request(10).expect_next_n([1, 2, 4, 5]).expect_complete();
}

// A Flow with mapAsync must: resume after already failed future
#[test]
fn a_flow_with_map_async_must_resume_after_already_failed_future() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async(4, resuming(), |n: i32| Ok(ready(if n == 3 { Err(te("err3")) } else { Ok(n) }))),
  );
  probe.request(10).expect_next_n([1, 2, 4, 5]).expect_complete();
}

// A Flow with mapAsync must: resume after multiple failures
#[test]
fn a_flow_with_map_async_must_resume_after_multiple_failures() {
  let futures: Vec<Result<Result<String, StreamError>, StreamError>> =
    (1..=5).map(|n| Err(te(&format!("failure{n}")))).chain([Ok("happy!".to_string())]).map(Ok).collect();
  let mut probe = AsyncTimeProbe::<Result<String, StreamError>, String>::from_elements(
    futures,
    map_async(2, resuming(), |outcome: Result<String, StreamError>| Ok(ready(outcome))),
  );
  // `Sink.head`
  probe.request(1).expect_next("happy!".to_string());
}

// A Flow with mapAsync must: complete without requiring further demand (parallelism = 1)
#[test]
fn a_flow_with_map_async_must_complete_without_requiring_further_demand_parallelism_1() {
  AsyncTimeProbe::<i32, i32>::from_elements(
    elements([1]),
    map_async(1, stopping(), |v: i32| Ok(DispatchedFuture::successful(v))),
  )
  .request(1)
  .expect_next(1)
  .expect_complete();
}

// A Flow with mapAsync must: complete without requiring further demand with already completed future (parallelism = 1)
#[test]
fn a_flow_with_map_async_must_complete_without_requiring_further_demand_with_already_completed_future_parallelism_1() {
  AsyncTimeProbe::<i32, i32>::from_elements(elements([1]), map_async(1, stopping(), |v: i32| Ok(ready(Ok(v)))))
    .request(1)
    .expect_next(1)
    .expect_complete();
}

// A Flow with mapAsync must: complete without requiring further demand (parallelism = 2)
#[test]
fn a_flow_with_map_async_must_complete_without_requiring_further_demand_parallelism_2() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements([1, 2]),
    map_async(2, stopping(), |v: i32| Ok(DispatchedFuture::successful(v))),
  );
  probe.request(2).expect_next_n([1, 2]);
  probe.expect_complete();
}

// A Flow with mapAsync must: complete without requiring further demand with already completed future (parallelism = 2)
#[test]
fn a_flow_with_map_async_must_complete_without_requiring_further_demand_with_already_completed_future_parallelism_2() {
  let mut probe =
    AsyncTimeProbe::<i32, i32>::from_elements(elements([1, 2]), map_async(2, stopping(), |v: i32| Ok(ready(Ok(v)))));
  probe.request(2).expect_next_n([1, 2]);
  probe.expect_complete();
}

// A Flow with mapAsync must: finish after future failure
#[test]
fn a_flow_with_map_async_must_finish_after_future_failure() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=3),
    map_async(1, resuming(), |n: i32| Ok(DispatchedFuture::of(if n == 3 { Err(te("err3b")) } else { Ok(n) }))),
  );
  // `.grouped(10).runWith(Sink.head)`
  assert_eq!(run_seq(&mut probe), vec![1, 2]);
}

// A Flow with mapAsync must: resume when mapAsync throws
#[test]
fn a_flow_with_map_async_must_resume_when_map_async_throws() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async(4, resuming(), |n: i32| if n == 3 { Err(te("err4")) } else { Ok(DispatchedFuture::successful(n)) }),
  );
  probe.request(10).expect_next_n([1, 2, 4, 5]).expect_complete();
}

// Not upstream cases (#2450). A panic is Rust's thrown exception: in `f` it is a failure to produce
// the future, and while the future is polled it is a failed future.

/// `Future { throw ... }` on the dispatcher: pending first, then panics when it is polled again.
async fn panics_later(element: i32) -> Result<i32, StreamError> {
  let element = DispatchedFuture::successful(element).await?;
  assert!(element != 3, "err5");
  Ok(element)
}

/// The function panics instead of returning an error.
#[test]
fn a_flow_with_map_async_must_resume_when_map_async_panics() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async(4, resuming(), |n: i32| {
      assert!(n != 3, "err4");
      Ok(DispatchedFuture::successful(n))
    }),
  );
  probe.request(10).expect_next_n([1, 2, 4, 5]).expect_complete();
}

/// The future panics, at its first poll or later.
#[test]
fn a_flow_with_map_async_must_resume_after_a_future_panics() {
  let mut later =
    AsyncTimeProbe::<i32, i32>::from_elements(elements(1..=5), map_async(4, resuming(), |n: i32| Ok(panics_later(n))));
  later.request(10).expect_next_n([1, 2, 4, 5]).expect_complete();
  let mut at_once = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=5),
    map_async(4, resuming(), |n: i32| {
      Ok(async move {
        assert!(n != 3, "err5");
        Ok(n)
      })
    }),
  );
  at_once.request(10).expect_next_n([1, 2, 4, 5]).expect_complete();
}

/// The decider sees each panic once.
#[test]
fn a_flow_with_map_async_must_signal_a_panic_once_the_decider_stops() {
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
    map_async(1, decider.clone(), |n: i32| {
      assert!(n != 3, "err4");
      Ok(DispatchedFuture::successful(n))
    }),
  );
  probe.request(10);
  expect_error_message(&mut probe, "err4");
  assert_eq!(decided.load(Ordering::SeqCst), 1);
  let mut probe =
    AsyncTimeProbe::<i32, i32>::from_elements(elements(1..=5), map_async(1, decider, |n: i32| Ok(panics_later(n))));
  probe.request(10);
  expect_error_message(&mut probe, "err5");
  assert_eq!(decided.load(Ordering::SeqCst), 2);
}

// A Flow with mapAsync must: should handle cancel properly
#[test]
fn a_flow_with_map_async_should_handle_cancel_properly() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(map_async(4, stopping(), |n: i32| Ok(ready(Ok(n)))));
  assert!(probe.upstream_has_room(), "the upstream subscription is requested");
  probe.cancel();
  probe.expect_cancellation();
}

// A Flow with mapAsync must: not run more futures than configured
#[test]
fn a_flow_with_map_async_must_not_run_more_futures_than_configured() {
  const PARALLELISM: usize = 8;
  const N: i32 = 10_000;
  let counter = Arc::new(AtomicUsize::new(0));
  let queue: Promises<i32> = Arc::default();
  let (keep_counter, keep_queue) = (counter.clone(), queue.clone());
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(
    elements(1..=N),
    map_async(PARALLELISM as i32, stopping(), move |_n: i32| {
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

/// `case TE("this has gone too far") => failCount.incrementAndGet(); Supervision.resume`.
fn counting_decider(fail_count: &Arc<AtomicUsize>) -> SupervisionDecider {
  let fail_count = fail_count.clone();
  SupervisionDecider::on_error_continue(
    |error| error.downcast_ref().is_some_and(|Te(message)| message == "this has gone too far"),
    move |_error| {
      fail_count.fetch_add(1, Ordering::SeqCst);
    },
  )
}

// A Flow with mapAsync must: not invoke the decider twice for the same failed future
#[test]
fn a_flow_with_map_async_must_not_invoke_the_decider_twice_for_the_same_failed_future() {
  let fail_count = Arc::new(AtomicUsize::new(0));
  let mut probe = AsyncTimeProbe::<bool, bool>::from_elements(
    elements([true, false]),
    map_async(1, counting_decider(&fail_count), |elem: bool| {
      Ok(DispatchedFuture::of(if elem { Err(te("this has gone too far")) } else { Ok(elem) }))
    }),
  );
  assert_eq!(run_seq(&mut probe), vec![false]);
  assert_eq!(fail_count.load(Ordering::SeqCst), 1);
}

// A Flow with mapAsync must: not invoke the decider twice for the same already failed future
#[test]
fn a_flow_with_map_async_must_not_invoke_the_decider_twice_for_the_same_already_failed_future() {
  let fail_count = Arc::new(AtomicUsize::new(0));
  let mut probe = AsyncTimeProbe::<bool, bool>::from_elements(
    elements([true, false]),
    map_async(1, counting_decider(&fail_count), |elem: bool| {
      Ok(ready(if elem { Err(te("this has gone too far")) } else { Ok(elem) }))
    }),
  );
  assert_eq!(run_seq(&mut probe), vec![false]);
  assert_eq!(fail_count.load(Ordering::SeqCst), 1);
}

// A Flow with mapAsync must: not invoke the decider twice for the same failure to produce a future
#[test]
fn a_flow_with_map_async_must_not_invoke_the_decider_twice_for_the_same_failure_to_produce_a_future() {
  let fail_count = Arc::new(AtomicUsize::new(0));
  let mut probe = AsyncTimeProbe::<bool, bool>::from_elements(
    elements([true, false]),
    map_async(1, counting_decider(&fail_count), |elem: bool| {
      if elem {
        Err(te("this has gone too far"))
      } else {
        Ok(DispatchedFuture::successful(elem))
      }
    }),
  );
  assert_eq!(run_seq(&mut probe), vec![false]);
  assert_eq!(fail_count.load(Ordering::SeqCst), 1);
}

// A future completed with Pekko's `null` completes here with `None` (`new_optional`).

// A Flow with mapAsync must: ignore element when future is completed with null
#[test]
fn a_flow_with_map_async_must_ignore_element_when_future_is_completed_with_null() {
  let mut probe = AsyncTimeProbe::<i32, String>::from_elements(
    elements([1, 2, 3]),
    map_async_optional(2, |n: i32| Ok(ready(Ok(if n == 2 { None } else { Some(n.to_string()) })))),
  );
  let result = run_seq(&mut probe);
  assert_eq!(result, vec!["1", "3"]);
}

// A Flow with mapAsync must: continue emitting after a sequence of nulls
#[test]
fn a_flow_with_map_async_must_continue_emitting_after_a_sequence_of_nulls() {
  let mut probe = AsyncTimeProbe::<i32, String>::from_elements(
    elements(0..=102),
    map_async_optional(3, |value: i32| {
      Ok(ready(Ok(if value == 0 || value >= 100 { Some(value.to_string()) } else { None })))
    }),
  );
  let result = run_seq(&mut probe);
  assert_eq!(result, vec!["0", "100", "101", "102"]);
}

// A Flow with mapAsync must: complete without emitting any element after a sequence of nulls only
#[test]
fn a_flow_with_map_async_must_complete_without_emitting_any_element_after_a_sequence_of_nulls_only() {
  let mut probe = AsyncTimeProbe::<i32, String>::from_elements(
    elements(0..=200),
    map_async_optional(3, |_value: i32| Ok(ready(Ok(None::<String>)))),
  );
  assert!(run_seq(&mut probe).is_empty());
}

// A Flow with mapAsync must: complete stage if future with null result is completed last
#[test]
fn a_flow_with_map_async_must_complete_stage_if_future_with_null_result_is_completed_last() {
  // The future of 2 waits for a latch that the other two elements count down.
  let latch = Arc::new(AtomicUsize::new(0));
  let held: Arc<Mutex<Option<TestPromise<Option<String>>>>> = Arc::default();
  let (keep_latch, keep_held) = (latch.clone(), held.clone());
  let mut probe = AsyncTimeProbe::<i32, String>::from_elements(
    elements([1, 2, 3]),
    map_async_optional(2, move |n: i32| {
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
  let result = run_seq(&mut probe);
  assert_eq!(result, vec!["1", "3"]);
}
