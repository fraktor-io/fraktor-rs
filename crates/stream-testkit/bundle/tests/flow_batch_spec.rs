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
  error::Error,
  fmt,
  sync::{
    atomic::{AtomicI32, Ordering},
    Arc,
  },
};

use fraktor_stream_kernel::kernel::traversal::NotUsed;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{BatchStage, BufferStage, FlowStage, MapStage, OverflowStrategy},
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

/// `costFn` throws for element 3 (`i == 3`) and weighs others with `cost`.
fn throwing_cost(cost: impl Fn(i32) -> i64 + Send + Sync + 'static) -> impl Fn(&i32) -> Result<i64, Boom> + Send {
  move |i: &i32| if *i == 3 { Err(Boom) } else { Ok(cost(*i)) }
}

/// `costFn` that throws on the second evaluation of element 3 (once in `onPush`, again in `flush`).
fn second_three_throws(
  calls: &Arc<AtomicI32>,
  cost: impl Fn(i32) -> i64 + Send + Sync + 'static,
) -> impl Fn(&i32) -> Result<i64, Boom> + Send {
  let calls = calls.clone();
  move |i: &i32| {
    if *i == 3 && calls.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
      return Err(Boom);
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

#[test]
fn work_on_a_variable_rate_chain() {
  let operators = vec![summing(100), Arc::new(MapStage::new(|i: i32| i)) as Arc<dyn FlowStage<Mat = NotUsed>>];
  assert_eq!(sum(operators, (1..=1000).collect()).expect("completes"), 500_500);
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
  let batch = BatchStage::try_weighted(10, throwing_cost(i64::from), |i: i32| Ok::<i32, Boom>(i), add);
  let error = sum(vec![supervised(batch, SupervisionDecider::stopping())], (1..=5).collect()).unwrap_err();
  assert!(error.downcast_ref::<Boom>().is_some());
}

#[test]
fn fail_stream_when_cost_fn_throws_and_supervision_defaults_to_stop() {
  let batch = BatchStage::try_weighted(10, throwing_cost(i64::from), |i: i32| Ok::<i32, Boom>(i), add);
  let error = sum(vec![Arc::new(batch)], (1..=5).collect()).unwrap_err();
  assert!(error.downcast_ref::<Boom>().is_some());
}

#[test]
fn resume_when_cost_fn_throws_and_supervision_is_resume() {
  let batch = BatchStage::try_weighted(i64::MAX, throwing_cost(i64::from), |i: i32| Ok::<i32, Boom>(i), add);
  assert_eq!(sum(vec![supervised(batch, SupervisionDecider::resuming())], (1..=5).collect()).unwrap(), 12);
}

#[test]
fn keep_the_accumulated_batch_when_cost_fn_throws_and_supervision_is_resume() {
  let batch = BatchStage::try_weighted(i64::MAX, throwing_cost(|_| 1), |i: i32| Ok::<i32, Boom>(i), add);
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
  let batch = BatchStage::try_weighted(i64::MAX, throwing_cost(|_| 1), |i: i32| Ok::<i32, Boom>(i), add);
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
  let batch = BatchStage::try_weighted(3, second_three_throws(&calls, i64::from), |i: i32| Ok::<i32, Boom>(i), add);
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
  let batch = BatchStage::try_weighted(2, second_three_throws(&calls, |_| 1), |i: i32| Ok::<i32, Boom>(i), add);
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
  let calls = Arc::new(AtomicI32::new(0));
  let batch = BatchStage::try_weighted(2, second_three_throws(&calls, |_| 1), |i: i32| Ok::<i32, Boom>(i), add);
  let mut probe = manual(vec![Arc::new(batch)]);
  probe.send_next(1);
  probe.send_next(2);
  probe.send_next(3);
  probe.expect_no_message();
  probe.request(1).expect_next(3);
  assert!(probe.expect_error().downcast_ref::<Boom>().is_some());
  assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn complete_when_pending_seed_throws_at_end_of_stream_and_supervision_is_restart() {
  let batch =
    BatchStage::try_weighted(1, |_: &i32| Ok::<i64, Boom>(1), |i: i32| if i == 2 { Err(Boom) } else { Ok(i) }, add);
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
    |i: &i32| Ok::<i64, Boom>(i64::from(*i)),
    |i: i32| if i == 1 { Err(Boom) } else { Ok(i) },
    add,
  );
  assert_eq!(sum(vec![supervised(batch, SupervisionDecider::resuming())], (1..=5).collect()).unwrap(), 2 + 3 + 4 + 5);
}

#[test]
fn resume_when_aggregate_throws_in_on_push_and_supervision_is_resume() {
  let batch = BatchStage::try_weighted(
    10,
    |_: &i32| Ok::<i64, Boom>(1),
    |i: i32| Ok::<i32, Boom>(i),
    |acc: &mut i32, i| if i == 3 { Err(Boom) } else { add(acc, i) },
  );
  let mut probe = manual(vec![supervised(batch, SupervisionDecider::resuming())]);
  for i in 1..=5 {
    probe.send_next(i);
  }
  probe.send_complete();
  probe.expect_no_message();
  probe.request(1).expect_next(1 + 2 + 4 + 5).expect_complete();
}

fn add(sum: &mut i32, i: i32) -> Result<(), Boom> {
  *sum = sum.checked_add(i).ok_or(Boom)?;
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
