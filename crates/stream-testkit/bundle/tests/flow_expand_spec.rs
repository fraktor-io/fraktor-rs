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

//! Port of `stream-tests/.../scaladsl/FlowExpandSpec.scala` (#1889).
//!
//! The probe fuses upstream, `expand`, and downstream on one interpreter, without the input
//! buffer that Pekko's `TestPublisher` subscription adds. `publisher.pending` and
//! `unsafeSendNext` therefore become one element sent per upstream request, and the
//! backpressure assertion stays `publisher.expectNoMessage`.

extern crate fraktor_actor;

use std::{error::Error, fmt, iter, sync::Arc};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes, error::StreamError, operators::expand::ExpandStage, supervision::SupervisionDecider,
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

fn manual<Out: fmt::Debug + PartialEq + Send + Sync + 'static>(
  stage: ExpandStage<i32, Out>,
) -> LinearStreamProbe<i32, Out> {
  LinearStreamProbe::manual(vec![Arc::new(stage)], &Attributes::none())
}

fn supervised<Out: Send + 'static>(stage: ExpandStage<i32, Out>, decider: SupervisionDecider) -> ExpandStage<i32, Out> {
  stage.with_attributes(Attributes::supervision_strategy(decider))
}

fn run_seq(stage: ExpandStage<i32, i32>, elements: Vec<i32>) -> Result<Vec<i32>, StreamError> {
  LinearStreamProbe::<i32, i32>::from_elements(elements, vec![Arc::new(stage)]).run_to_seq()
}

fn repeat_last(i: i32) -> impl Iterator<Item = i32> {
  iter::repeat(i)
}

/// `Iterator(1, 10, 11)` for 1, a throwing expander for 2, `Iterator.single(i)` otherwise.
fn throwing_on_two(i: i32) -> Result<Vec<Result<i32, Boom>>, Boom> {
  match i {
    | 1 => Ok(vec![Ok(1), Ok(10), Ok(11)]),
    | 2 => Err(Boom),
    | other => Ok(vec![Ok(other)]),
  }
}

/// An iterator whose `next()` throws (`hasNext` is true) for 3, `Iterator.single(i)` otherwise.
fn iterator_throwing_on_three(i: i32) -> Vec<Result<i32, Boom>> {
  if i == 3 {
    vec![Err(Boom)]
  } else {
    vec![Ok(i)]
  }
}

/// An iterator whose first `hasNext` yields `value` and whose second one throws.
fn second_has_next_throws(value: i32) -> Vec<Result<i32, Boom>> {
  vec![Ok(value), Err(Boom)]
}

#[test]
fn pass_through_elements_unchanged_when_there_is_no_rate_difference() {
  let mut probe = manual(ExpandStage::new(iter::once));
  for i in 1..=100 {
    probe.send_next(i);
    probe.request_next(i);
  }
  probe.cancel(None);
}

#[test]
fn expand_elements_while_upstream_is_silent() {
  let mut probe = manual(ExpandStage::new(repeat_last));
  probe.send_next(42);
  for _ in 1..=100 {
    probe.request_next(42);
  }
  probe.send_next(-42);
  probe.expect_no_message();
  probe.request_next(-42);
  probe.cancel(None);
}

#[test]
fn do_not_drop_last_element() {
  let mut probe = manual(ExpandStage::new(repeat_last));
  probe.send_next(1);
  probe.request_next(1);
  probe.send_next(2);
  probe.send_complete();
  probe.expect_no_message();
  probe.request_next(2);
  probe.expect_complete();
}

/// `Source(1 to 100)` through a `stage` that repeats each element without end.
///
/// The receiver and the source are slow in turn. While the receiver is silent, an element waits in `stage` and the
/// source gets no request. While the source is silent, the receiver asks for the same element again and again.
pub(crate) fn run_at_a_variable_rate(stage: ExpandStage<i32, i32>) {
  let mut probe = manual(stage);
  // The receiver asks before the first element is there.
  probe.expect_request().expect_no_upstream_message();
  probe.request(1).expect_no_message();
  probe.send_next(1).expect_next(1);

  for (i, times) in (2..100).zip([1, 4, 1, 1, 9].into_iter().cycle()) {
    probe.expect_request().send_next(i);
    probe.expect_no_message().expect_no_upstream_message();
    for _ in 0..times {
      probe.request_next(i).expect_no_message();
    }
  }

  // The source completes behind an element that the receiver has not asked for yet.
  probe.expect_request().send_next(100).send_complete();
  probe.expect_no_message().expect_no_upstream_message();
  probe.request(2).expect_next(100).expect_complete();
}

/// `FlowExpandSpec.scala:99-108`. A random `Thread.sleep` in `map` varies the rate there. Here the turns are fixed, so
/// that `Ops.scala:1237-1296` gives every element that the receiver gets.
#[test]
fn work_on_a_variable_rate_chain() {
  run_at_a_variable_rate(ExpandStage::new(repeat_last));
}

#[test]
fn backpressure_publisher_when_subscriber_is_slower() {
  let mut probe = manual(ExpandStage::new(repeat_last));
  probe.send_next(1);
  probe.request_next(1);
  probe.request_next(1);
  probe.expect_request().expect_request();
  probe.send_next(2);
  probe.expect_no_upstream_message();
  probe.request(2).expect_next(2).expect_next(2);
  probe.expect_request();
}

#[test]
fn work_properly_with_finite_extrapolations() {
  let mut probe = manual(ExpandStage::new(|i: i32| (0..3).map(move |n| (i, n))));
  probe.send_next(1);
  probe.request(4).expect_next((1, 0)).expect_next((1, 1)).expect_next((1, 2)).expect_no_message();
  probe.send_next(2);
  probe.send_complete();
  probe.expect_next((2, 0)).expect_complete();
}

#[test]
fn fail_stream_when_expander_throws_and_supervision_is_stop() {
  let stage = supervised(ExpandStage::try_new(iterator_free_throw_on_three), SupervisionDecider::stopping());
  assert!(run_seq(stage, (1..=5).collect()).unwrap_err().downcast_ref::<Boom>().is_some());
}

#[test]
fn fail_stream_when_expander_throws_and_supervision_defaults_to_stop() {
  let stage = ExpandStage::try_new(iterator_free_throw_on_three);
  assert!(run_seq(stage, (1..=5).collect()).unwrap_err().downcast_ref::<Boom>().is_some());
}

/// The expander itself throws for 3 (`if (i == 3) throw ex else Iterator.single(i)`).
fn iterator_free_throw_on_three(i: i32) -> Result<Vec<Result<i32, Boom>>, Boom> {
  if i == 3 {
    Err(Boom)
  } else {
    Ok(vec![Ok(i)])
  }
}

#[test]
fn resume_and_keep_current_extrapolation_when_expander_throws() {
  let mut probe = manual(supervised(ExpandStage::try_new(throwing_on_two), SupervisionDecider::resuming()));
  probe.send_next(1);
  probe.request_next(1);
  probe.send_next(2);
  probe.request_next(10);
  probe.cancel(None);
}

#[test]
fn complete_immediately_on_upstream_finish_if_expanded_is_true() {
  let mut probe =
    LinearStreamProbe::<i32, i32>::from_elements(vec![1], vec![Arc::new(ExpandStage::new(|_: i32| [1, 2, 3]))]);
  probe.request_next(1);
  probe.expect_complete();
}

#[test]
fn restart_and_reset_current_extrapolation_when_expander_throws() {
  let mut probe = manual(supervised(ExpandStage::try_new(throwing_on_two), SupervisionDecider::restarting()));
  probe.send_next(1);
  probe.request_next(1);
  probe.send_next(2);
  probe.request(1).expect_no_message();
  probe.send_next(3);
  probe.request_next(3);
  probe.cancel(None);
}

#[test]
fn resume_when_iterator_produced_by_expander_throws_during_iteration() {
  let stage = supervised(
    ExpandStage::try_new(|i: i32| Ok::<_, Boom>(iterator_throwing_on_three(i))),
    SupervisionDecider::resuming(),
  );
  assert_eq!(run_seq(stage, (1..=4).collect()).unwrap(), vec![1, 2, 4]);
}

#[test]
fn restart_when_iterator_produced_by_expander_throws_during_iteration() {
  let stage = supervised(
    ExpandStage::try_new(|i: i32| Ok::<_, Boom>(iterator_throwing_on_three(i))),
    SupervisionDecider::restarting(),
  );
  assert_eq!(run_seq(stage, (1..=4).collect()).unwrap(), vec![1, 2, 4]);
}

#[test]
fn fail_stream_when_iterator_throws_during_upstream_completion() {
  let stage = ExpandStage::try_new(|_: i32| Ok::<_, Boom>(second_has_next_throws(1)));
  let mut probe = manual(supervised(stage, SupervisionDecider::stopping()));
  probe.request(1);
  probe.send_next(1);
  probe.expect_next(1);
  probe.send_complete();
  assert!(probe.expect_error().downcast_ref::<Boom>().is_some());
}

#[test]
fn resume_and_complete_when_iterator_throws_during_upstream_completion_with_no_pending_pull() {
  let stage = ExpandStage::try_new(|_: i32| Ok::<_, Boom>(second_has_next_throws(1)));
  let mut probe = manual(supervised(stage, SupervisionDecider::resuming()));
  probe.request(1);
  probe.send_next(1);
  probe.expect_next(1);
  probe.send_complete();
  probe.expect_complete();
}

#[test]
fn resume_when_iterator_throws_during_on_pull_with_expanded_true() {
  let stage =
    ExpandStage::try_new(|i: i32| Ok::<_, Boom>(if i == 2 { second_has_next_throws(2) } else { vec![Ok(i)] }));
  let mut probe = manual(supervised(stage, SupervisionDecider::resuming()));
  probe.request(1);
  probe.send_next(1);
  probe.expect_next(1);
  probe.request(1);
  probe.send_next(2);
  probe.expect_next(2);
  probe.request(1);
  probe.send_next(3);
  probe.expect_next(3);
  probe.send_complete();
  probe.expect_complete();
}
