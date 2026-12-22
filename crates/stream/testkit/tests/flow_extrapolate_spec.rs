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

//! Port of `stream-tests/.../scaladsl/FlowExtrapolateSpec.scala` (#1889).
//!
//! The probe fuses upstream, `extrapolate`, and downstream on one interpreter, without the input
//! buffer that Pekko's `TestPublisher` subscription adds. An element is therefore sent only after
//! upstream has requested it: `initial` is a prepended element, so upstream is first requested
//! by the downstream pull that takes `initial`. `publisher.pending` and `unsafeSendNext` become one
//! element sent per upstream request, and the backpressure assertion stays
//! `publisher.expectNoMessage`.

extern crate fraktor_actor;

use std::{collections::BTreeSet, error::Error, fmt, iter, sync::Arc};

use fraktor_stream_kernel::kernel::traversal::NotUsed;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  operators::{expand::ExpandStage, FlowStage, MapStage},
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

fn manual<Out: fmt::Debug + PartialEq + Send + Sync + 'static>(
  stage: ExpandStage<i32, Out>,
) -> LinearStreamProbe<i32, Out> {
  LinearStreamProbe::manual(vec![Arc::new(stage)], &Attributes::none())
}

fn supervised(stage: ExpandStage<i32, i32>, decider: SupervisionDecider) -> ExpandStage<i32, i32> {
  stage.with_attributes(Attributes::supervision_strategy(decider))
}

fn repeat_last(i: i32) -> impl Iterator<Item = i32> {
  iter::repeat(i)
}

fn nothing(_: i32) -> iter::Empty<i32> {
  iter::empty()
}

/// For 3, an iterator whose `hasNext` and `next` both throw; `Iterator.empty` otherwise.
fn throwing_on_three(i: i32) -> Vec<Result<i32, Boom>> {
  if i == 3 {
    vec![Err(Boom)]
  } else {
    Vec::new()
  }
}

#[test]
fn pass_through_elements_unchanged_when_there_is_no_rate_difference() {
  let mut probe = manual(ExpandStage::extrapolate(|i: &i32| nothing(*i), None));
  for i in 1..=100 {
    probe.send_next(i);
    probe.request_next(i);
  }
  probe.cancel(None);
}

#[test]
fn extrapolate_from_elements_while_upstream_is_silent() {
  let mut probe = manual(ExpandStage::extrapolate(|e: &i32| iter::repeat(e + 1), None));
  probe.send_next(42);
  probe.request_next(42);
  for _ in 1..=100 {
    probe.request_next(42 + 1);
  }
  probe.send_next(-42);
  probe.expect_no_message();
  probe.request_next(-42);
  probe.cancel(None);
}

#[test]
fn always_emit_the_initial_element_first() {
  let test_init = 44;
  let mut probe = manual(ExpandStage::extrapolate(|i: &i32| repeat_last(*i), Some(test_init)));
  probe.expect_no_upstream_message();
  probe.request_next(test_init);
  probe.expect_request();
  probe.send_next(42);
  probe.request_next(42);
  probe.cancel(None);
}

#[test]
fn do_not_drop_the_last_element() {
  let mut probe = manual(ExpandStage::extrapolate(|i: &i32| nothing(*i), None));
  probe.send_next(1);
  probe.request_next(1);
  probe.send_next(2);
  probe.send_complete();
  probe.expect_no_message();
  probe.request_next(2);
  probe.expect_complete();
}

#[test]
fn work_on_a_variable_rate_chain() {
  let operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>> =
    vec![Arc::new(MapStage::new(|i: i32| i)), Arc::new(ExpandStage::extrapolate(|i: &i32| repeat_last(*i), None))];
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements((1..=100).collect(), operators);
  let seen: BTreeSet<i32> = probe.run_to_seq().expect("completes").into_iter().collect();
  assert_eq!(seen, (1..=100).collect());
}

#[test]
fn backpressure_publisher_when_subscriber_is_slower() {
  let mut probe = manual(ExpandStage::extrapolate(|i: &i32| repeat_last(*i), None));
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
fn stop_when_extrapolator_throws_during_iterator_evaluation() {
  let mut probe = manual(supervised(
    ExpandStage::try_extrapolate(|i: &i32| Ok::<_, Boom>(throwing_on_three(*i)), None),
    SupervisionDecider::stopping(),
  ));
  probe.send_next(3);
  probe.request_next(3);
  probe.request(1);
  assert!(probe.expect_error().downcast_ref::<Boom>().is_some());
}

#[test]
fn resume_when_extrapolator_throws_during_iterator_evaluation() {
  let mut probe = manual(supervised(
    ExpandStage::try_extrapolate(|i: &i32| Ok::<_, Boom>(throwing_on_three(*i)), None),
    SupervisionDecider::resuming(),
  ));
  probe.send_next(3);
  probe.request_next(3);
  probe.request(1).expect_no_message();
  probe.send_next(4);
  probe.request_next(4);
  probe.cancel(None);
}

#[test]
fn restart_when_extrapolator_throws_during_iterator_evaluation() {
  let mut probe = manual(supervised(
    ExpandStage::try_extrapolate(|i: &i32| Ok::<_, Boom>(throwing_on_three(*i)), None),
    SupervisionDecider::restarting(),
  ));
  probe.send_next(3);
  probe.request_next(3);
  probe.request(1).expect_no_message();
  probe.send_next(4);
  probe.request_next(4);
  probe.cancel(None);
}

#[test]
fn fail_stream_when_extrapolator_iterator_throws_during_upstream_completion() {
  let stage = ExpandStage::try_extrapolate(|_: &i32| Ok::<_, Boom>(vec![Ok(99), Err(Boom)]), None);
  let mut probe = manual(supervised(stage, SupervisionDecider::stopping()));
  probe.request(2);
  probe.send_next(1);
  probe.expect_next(1);
  probe.expect_next(99);
  probe.send_complete();
  assert!(probe.expect_error().downcast_ref::<Boom>().is_some());
}
