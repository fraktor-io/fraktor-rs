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

//! Port of `stream-tests/.../scaladsl/FlowBatchSpec.scala` (#1889).

extern crate fraktor_actor;

use std::{
  collections::VecDeque,
  error::Error,
  fmt,
  panic::panic_any,
  sync::{
    atomic::{AtomicI32, AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::traversal::NotUsed;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{BatchStage, BufferStage, FlowStage, OverflowStrategy},
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

#[derive(Debug)]
struct Boom;

impl fmt::Display for Boom {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("boom")
  }
}

impl Error for Boom {}

fn supervised<In: Send + 'static, Out: Send + 'static>(
  stage: BatchStage<In, Out>,
  decider: SupervisionDecider,
) -> Arc<dyn FlowStage<Mat = NotUsed>> {
  Arc::new(stage.with_attributes(Attributes::supervision_strategy(decider)))
}

fn sum(operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>, elements: Vec<i32>) -> Result<i32, StreamError> {
  LinearStreamProbe::<i32, i32>::from_elements(elements, operators).run_to_seq().map(|seq| seq.into_iter().sum())
}

fn manual(operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>) -> LinearStreamProbe<i32, i32> {
  LinearStreamProbe::manual(operators, &Attributes::none())
}

fn summing(max: i64) -> Arc<dyn FlowStage<Mat = NotUsed>> {
  Arc::new(BatchStage::new(max, |i: i32| i, |sum: &mut i32, i| *sum += i))
}

/// `val ex = new RuntimeException("boom")`: one instance, which every clone shares.
fn boom() -> StreamError {
  StreamError::from_error(Boom)
}

/// `result.failed.futureValue shouldBe ex` and `subscriber.expectError(ex)`: another error that reads the same
/// does not pass.
#[track_caller]
fn assert_same_instance(actual: &StreamError, ex: &StreamError) {
  assert!(actual.same_instance(ex), "expected the instance that was raised, got another one: {actual:?}");
}

/// `costFn` throws `ex` for element 3 (`i == 3`) and weighs others with `cost`.
fn throwing_cost(
  ex: &StreamError,
  cost: impl Fn(i32) -> i64 + Send + Sync + 'static,
) -> impl Fn(&i32) -> Result<i64, StreamError> + Send {
  let ex = ex.clone();
  move |i: &i32| if *i == 3 { Err(ex.clone()) } else { Ok(cost(*i)) }
}

/// `costFn` that throws `ex` on the second evaluation of element 3 (once in `onPush`, again in `flush`).
fn second_three_throws(
  ex: &StreamError,
  calls: &Arc<AtomicI32>,
  cost: impl Fn(i32) -> i64 + Send + Sync + 'static,
) -> impl Fn(&i32) -> Result<i64, StreamError> + Send {
  let (ex, calls) = (ex.clone(), calls.clone());
  move |i: &i32| {
    if *i == 3 && calls.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
      return Err(ex.clone());
    }
    Ok(cost(*i))
  }
}

#[test]
fn pass_through_elements_unchanged_when_there_is_no_rate_difference() {
  let mut probe = manual(vec![summing(2)]);
  for i in 1..=100 {
    probe.request(1);
    probe.send_next(i);
    probe.expect_next(i);
  }
  probe.cancel(None);
}

#[test]
fn aggregate_elements_while_downstream_is_silent() {
  let batch = BatchStage::new(i64::MAX, |i: i32| vec![i], |ints: &mut Vec<i32>, i| ints.insert(0, i));
  let mut probe = LinearStreamProbe::<i32, Vec<i32>>::manual(vec![Arc::new(batch)], &Attributes::none());
  for i in 1..=10 {
    probe.send_next(i);
  }
  probe.expect_no_message();
  probe.request(1).expect_next(vec![10, 9, 8, 7, 6, 5, 4, 3, 2, 1]);
  probe.cancel(None);
}

/// `Source(1 to 1000).batch(max = 100, seed = i => i)(aggregate = (sum, i) => sum + i)` in front of a receiver that
/// repeats `pauses`: it lets that many elements wait in `batch`, and then it asks for one batch. A receiver that does
/// not pause gets the next element alone. Returns how many elements still wait when the source completes.
fn run_at_a_variable_rate(pauses: &[usize]) -> usize {
  const MAX: usize = 100;
  let aggregated = Arc::new(AtomicUsize::new(0));
  let calls = aggregated.clone();
  let batch = BatchStage::new(
    100,
    |i: i32| i,
    move |sum: &mut i32, i| {
      calls.fetch_add(1, Ordering::SeqCst);
      *sum += i;
    },
  );
  let mut probe = manual(vec![Arc::new(batch)]);
  let mut source = 1..=1000;
  let mut waiting = VecDeque::new();
  let (mut sizes, mut total) = (Vec::new(), 0);
  let mut receive = |probe: &mut LinearStreamProbe<i32, i32>, waiting: &mut VecDeque<i32>| {
    let size = waiting.len().min(MAX);
    let sum = waiting.drain(..size).sum();
    probe.expect_next(sum);
    sizes.push(size);
    total += sum;
  };

  for &pause in pauses.iter().cycle() {
    for i in source.by_ref().take(pause.saturating_sub(waiting.len())) {
      probe.expect_request().send_next(i);
      waiting.push_back(i);
    }
    if waiting.len() > MAX {
      probe.expect_no_upstream_message();
    }
    if source.is_empty() {
      break;
    }
    probe.expect_no_message().request(1);
    if waiting.is_empty() {
      let i = source.next().expect("the source is not at its end");
      probe.expect_no_message().expect_request().send_next(i);
      waiting.push_back(i);
    }
    receive(&mut probe, &mut waiting);
  }
  let left = waiting.len();
  probe.send_complete();
  while !waiting.is_empty() {
    probe.expect_no_message().request(1);
    receive(&mut probe, &mut waiting);
  }
  probe.expect_complete().expect_no_message();

  assert_eq!(total, 500_500);
  assert_eq!(aggregated.load(Ordering::SeqCst), 1000 - sizes.len(), "`aggregate` adds all but the seed of a batch");
  assert!(sizes.contains(&1) && sizes.contains(&MAX), "the rate does not vary: {sizes:?}");
  left
}

/// `FlowBatchSpec.scala:74-82`. A random `Thread.sleep` in `map` varies the rate there. Here the pauses are fixed, so
/// that `Ops.scala:1130-1202` gives the content of every batch.
#[test]
fn work_on_a_variable_rate_chain() {
  // The source completes behind a batch, and behind a full batch and the element that did not fit in it.
  assert_eq!(run_at_a_variable_rate(&[0, 3, 50, 100, 101]), 84);
  assert_eq!(run_at_a_variable_rate(&[0, 10, 101]), 101);
}

#[test]
fn backpressure_subscriber_when_upstream_is_slower() {
  let mut probe = manual(vec![summing(2)]);
  probe.request(1);
  probe.send_next(1);
  probe.expect_next(1);

  probe.request(1).expect_no_message();
  probe.send_next(2);
  probe.expect_next(2);

  probe.send_next(3);
  probe.send_next(4);
  probe.expect_no_message();
  probe.request(1).expect_next(7);

  probe.request(1).expect_no_message();
  probe.cancel(None);
}

#[test]
fn work_with_a_buffer_and_fold() {
  let operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>> =
    vec![summing(i64::MAX), Arc::new(BufferStage::<i32>::new(50, OverflowStrategy::Backpressure))];
  assert_eq!(sum(operators, (1..=50).collect()).expect("completes"), (1..=50).sum::<i32>());
}

#[test]
fn fail_stream_when_cost_fn_throws_and_supervision_is_stop() {
  let ex = boom();
  let batch = BatchStage::try_weighted(10, throwing_cost(&ex, i64::from), Ok, add);
  let error = sum(vec![supervised(batch, SupervisionDecider::stopping())], (1..=5).collect()).unwrap_err();
  assert_same_instance(&error, &ex);
}

#[test]
fn fail_stream_when_cost_fn_throws_and_supervision_defaults_to_stop() {
  let ex = boom();
  let batch = BatchStage::try_weighted(10, throwing_cost(&ex, i64::from), Ok, add);
  let error = sum(vec![Arc::new(batch)], (1..=5).collect()).unwrap_err();
  assert_same_instance(&error, &ex);
}

#[test]
fn resume_when_cost_fn_throws_and_supervision_is_resume() {
  let batch = BatchStage::try_weighted(i64::MAX, throwing_cost(&boom(), i64::from), Ok, add);
  assert_eq!(sum(vec![supervised(batch, SupervisionDecider::resuming())], (1..=5).collect()).unwrap(), 12);
}

#[test]
fn keep_the_accumulated_batch_when_cost_fn_throws_and_supervision_is_resume() {
  let batch = BatchStage::try_weighted(i64::MAX, throwing_cost(&boom(), |_| 1), Ok, add);
  let mut probe = manual(vec![supervised(batch, SupervisionDecider::resuming())]);
  for i in 1..=5 {
    probe.send_next(i);
  }
  probe.send_complete();
  probe.expect_no_message();
  probe.request(1).expect_next(1 + 2 + 4 + 5).expect_complete();
}

#[test]
fn reset_the_accumulated_batch_when_cost_fn_throws_and_supervision_is_restart() {
  let batch = BatchStage::try_weighted(i64::MAX, throwing_cost(&boom(), |_| 1), Ok, add);
  let mut probe = manual(vec![supervised(batch, SupervisionDecider::restarting())]);
  for i in 1..=5 {
    probe.send_next(i);
  }
  probe.send_complete();
  probe.expect_no_message();
  probe.request(1).expect_next(4 + 5).expect_complete();
}

#[test]
fn restart_and_continue_when_pending_element_cost_fn_throws_during_flush() {
  let calls = Arc::new(AtomicI32::new(0));
  let batch = BatchStage::try_weighted(3, second_three_throws(&boom(), &calls, i64::from), Ok, add);
  let mut probe = manual(vec![supervised(batch, SupervisionDecider::restarting())]);
  probe.send_next(1);
  probe.send_next(2);
  probe.send_next(3);
  probe.expect_no_message();
  probe.request(1).expect_next(3);
  probe.send_next(4);
  probe.send_complete();
  probe.request(1).expect_next(4).expect_complete();
  assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn resume_and_continue_when_pending_element_cost_fn_throws_during_flush() {
  let calls = Arc::new(AtomicI32::new(0));
  let batch = BatchStage::try_weighted(2, second_three_throws(&boom(), &calls, |_| 1), Ok, add);
  let mut probe = manual(vec![supervised(batch, SupervisionDecider::resuming())]);
  probe.send_next(1);
  probe.send_next(2);
  probe.send_next(3);
  probe.expect_no_message();
  probe.request(1).expect_next(3);
  probe.send_next(4);
  probe.send_complete();
  probe.request(1).expect_next(4).expect_complete();
  assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn stop_with_the_original_exception_when_pending_element_cost_fn_throws_during_flush() {
  let ex = boom();
  let calls = Arc::new(AtomicI32::new(0));
  let batch = BatchStage::try_weighted(2, second_three_throws(&ex, &calls, |_| 1), Ok, add);
  let mut probe = manual(vec![Arc::new(batch)]);
  probe.send_next(1);
  probe.send_next(2);
  probe.send_next(3);
  probe.expect_no_message();
  probe.request(1).expect_next(3);
  assert_same_instance(&probe.expect_error(), &ex);
  assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn complete_when_pending_seed_throws_at_end_of_stream_and_supervision_is_restart() {
  let batch = BatchStage::try_weighted(1, |_: &i32| Ok(1), |i: i32| if i == 2 { Err(boom()) } else { Ok(i) }, add);
  let mut probe = manual(vec![supervised(batch, SupervisionDecider::restarting())]);
  probe.send_next(1);
  probe.send_next(2);
  probe.send_complete();
  probe.request(1).expect_next(1).expect_complete();
}

#[test]
fn resume_when_seed_throws_in_on_push_and_supervision_is_resume() {
  let batch = BatchStage::try_weighted(
    i64::MAX,
    |i: &i32| Ok(i64::from(*i)),
    |i: i32| if i == 1 { Err(boom()) } else { Ok(i) },
    add,
  );
  assert_eq!(sum(vec![supervised(batch, SupervisionDecider::resuming())], (1..=5).collect()).unwrap(), 2 + 3 + 4 + 5);
}

#[test]
fn resume_when_aggregate_throws_in_on_push_and_supervision_is_resume() {
  let batch = BatchStage::try_weighted(
    10,
    |_: &i32| Ok(1),
    Ok,
    |acc: &mut i32, i| if i == 3 { Err(boom()) } else { add(acc, i) },
  );
  let mut probe = manual(vec![supervised(batch, SupervisionDecider::resuming())]);
  for i in 1..=5 {
    probe.send_next(i);
  }
  probe.send_complete();
  probe.expect_no_message();
  probe.request(1).expect_next(1 + 2 + 4 + 5).expect_complete();
}

fn add(sum: &mut i32, i: i32) -> Result<(), StreamError> {
  *sum = sum.checked_add(i).ok_or_else(boom)?;
  Ok(())
}

#[test]
fn non_clone_batch_restarts_without_the_partial_update() {
  #[derive(Debug, PartialEq)]
  struct Bag(Vec<i32>);
  for (strategy, expected) in
    [(SupervisionDecider::restarting(), vec![3, 4]), (SupervisionDecider::resuming(), vec![1, 2, 3, 4])]
  {
    let batch = BatchStage::try_new(
      3,
      |i| Ok(Bag(vec![i])),
      |bag, i| {
        bag.0.push(i);
        if i == 2 {
          Err(Boom)
        } else {
          Ok(())
        }
      },
    );
    let mut probe = LinearStreamProbe::<i32, Bag>::manual(vec![supervised(batch, strategy)], &Attributes::none());
    for i in 1..=4 {
      probe.send_next(i);
    }
    probe.send_complete();
    probe.request(1).expect_next(Bag(expected)).expect_complete();
  }
}

/// Which call of a user function raises the error (`Ops.scala:1085-1101,1112-1127,1130-1161,1182-1194`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Site {
  CostOnPush,
  SeedOnPush,
  AggregateOnPush,
  CostInFlush,
  SeedInFlush,
  SeedAfterUpstreamFinish,
}

/// Raises `ex` at `site`, returned as an `Err` or thrown, and gives what the decider and the receiver got.
fn raise_at(site: Site, thrown: bool, ex: &StreamError) -> (Vec<StreamError>, StreamError) {
  let raise = {
    let ex = ex.clone();
    move |here: bool| match (here, thrown) {
      | (false, _) => Ok(()),
      | (true, false) => Err(ex.clone()),
      | (true, true) => panic_any(ex.clone()),
    }
  };
  let calls = AtomicI32::new(0);
  let (raise_seed, raise_aggregate) = (raise.clone(), raise.clone());
  let batch = BatchStage::try_weighted(
    1,
    move |i: &i32| {
      let call = if *i == 2 { calls.fetch_add(1, Ordering::SeqCst) + 1 } else { 0 };
      raise(matches!((site, call), (Site::CostOnPush, 1) | (Site::CostInFlush, 2)))?;
      Ok(i64::from(site != Site::AggregateOnPush))
    },
    move |i: i32| {
      let here = match site {
        | Site::SeedOnPush => i == 1,
        | Site::SeedInFlush | Site::SeedAfterUpstreamFinish => i == 2,
        | _ => false,
      };
      raise_seed(here).map(|()| i)
    },
    move |sum: &mut i32, i| raise_aggregate(site == Site::AggregateOnPush).and_then(|()| add(sum, i)),
  );
  let asked = Arc::new(Mutex::new(Vec::new()));
  let seen = asked.clone();
  let stopping = SupervisionDecider::new(move |error| {
    seen.lock().unwrap().push(error.clone());
    SupervisionDecider::stopping().decide(error)
  });
  let mut probe = manual(vec![supervised(batch, stopping)]);
  probe.send_next(1);
  if site != Site::SeedOnPush {
    probe.send_next(2);
  }
  if site == Site::SeedAfterUpstreamFinish {
    probe.send_complete();
  }
  if matches!(site, Site::CostInFlush | Site::SeedInFlush | Site::SeedAfterUpstreamFinish) {
    probe.expect_no_message();
    probe.request(1).expect_next(1);
  }
  let received = probe.expect_error();
  let asked = asked.lock().unwrap().clone();
  (asked, received)
}

/// `case NonFatal(ex) => decider(ex) match { case Supervision.Stop => failStage(ex) }`: both get the very error.
#[test]
fn an_error_of_a_user_function_reaches_the_decider_and_the_receiver_as_it_is() {
  for site in [
    Site::CostOnPush,
    Site::SeedOnPush,
    Site::AggregateOnPush,
    Site::CostInFlush,
    Site::SeedInFlush,
    Site::SeedAfterUpstreamFinish,
  ] {
    for thrown in [false, true] {
      let ex = boom();
      let (asked, received) = raise_at(site, thrown, &ex);
      assert_eq!(asked.len(), 1, "{site:?}, thrown: {thrown}: {asked:?}");
      assert!(asked[0].same_instance(&ex), "{site:?}, thrown: {thrown}: the decider got {:?}", asked[0]);
      assert!(received.same_instance(&ex), "{site:?}, thrown: {thrown}: the receiver got {received:?}");
    }
  }
}

/// `onUpstreamFailure` is not overridden (`GraphStage.scala:2134`): the failure passes without the decider.
#[test]
fn an_upstream_failure_passes_the_batch_as_it_is() {
  let ex = boom();
  let decider = SupervisionDecider::new(|error| panic!("the decider has no say: {error}"));
  let batch = BatchStage::new(1, |i: i32| i, |sum: &mut i32, i| *sum += i);
  let mut probe = manual(vec![supervised(batch, decider)]);
  probe.send_next(1);
  probe.send_next(2);
  probe.send_error(ex.clone());
  assert_same_instance(&probe.expect_error(), &ex);
}
